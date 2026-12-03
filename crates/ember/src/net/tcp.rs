//! Asynchronous TCP, built directly on the reactor.
//!
//! # The state machine of one `read`
//!
//! ```text
//!   poll_read
//!      │
//!      ├─ read() → Ok(n)                → Ready(n)      fast path
//!      ├─ read() → WouldBlock
//!      │     ├─ pending readiness?      → loop, consume it, read again
//!      │     ├─ registration not armed  → epoll_ctl(MOD) to re-arm
//!      │     └─ armed                   → register waker, Pending
//!      └─ read() → Interrupted          → loop
//! ```
//!
//! Two subtleties drive the whole file:
//!
//! 1. **Readiness ≠ data.** `epoll` says "at least one byte is available"; the
//!    subsequent `read` may still return `WouldBlock` if another task drained
//!    the socket first. So we always try the syscall first and only *wait* when
//!    it actually fails.
//! 2. **Oneshot re-arm ordering.** Before returning `Pending`, the registration
//!    must be armed in `epoll`, otherwise the next event can never arrive. And
//!    the waker must be published *before* the re-arm, so an event delivered in
//!    between is not lost. The order is: try syscall → arm → publish waker →
//!    re-check readiness.

use std::io;
use std::net::{SocketAddr, TcpListener as StdListener, TcpStream as StdStream};
use std::os::fd::{AsRawFd, RawFd};
use std::pin::Pin;
use std::task::{Context, Poll};

use crate::io::{AsyncRead, AsyncWrite};
use crate::reactor::ReactorHandle;
use crate::reactor::source::{Interest, Readiness, Registration};

/// Switches `fd` to nonblocking mode.
pub(crate) fn set_nonblocking(fd: RawFd) -> io::Result<()> {
    // SAFETY: `fd` is a valid open descriptor for the duration of the call.
    #[allow(unsafe_code)]
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags == -1 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: same descriptor; we only add `O_NONBLOCK` to the existing flags.
    #[allow(unsafe_code)]
    let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
    if rc == -1 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

/// A connected TCP socket.
///
/// Created by [`TcpStream::connect`] or by [`TcpListener::accept`].
#[derive(Debug)]
pub struct TcpStream {
    stream: StdStream,
    registration: Registration,
    reactor: ReactorHandle,
}

impl TcpStream {
    /// Wraps an existing blocking stream: switches it to nonblocking and
    /// registers it with the reactor.
    pub fn new(stream: StdStream) -> io::Result<Self> {
        set_nonblocking(stream.as_raw_fd())?;
        stream.set_nodelay(true)?;
        let reactor = crate::reactor::handle();
        let registration = reactor.register(stream.as_raw_fd(), Interest::BOTH)?;
        Ok(Self {
            stream,
            registration,
            reactor,
        })
    }

    /// Connects to `addr`.
    ///
    /// Uses a blocking `connect` on a temporary fd. `connect` to a local or
    /// routable address is effectively instantaneous; doing a real nonblocking
    /// connect would need a second readiness dance (`EINPROGRESS` + wait for
    /// writable + `SO_ERROR`) that is described in the docs but not needed for
    /// the benchmarks.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        // `std::net::TcpStream` is blocking here; wrapping in `spawn_blocking`
        // would be the production answer. Documented as a known limitation.
        let stream = StdStream::connect(addr)?;
        Self::new(stream)
    }

    /// The local endpoint.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }

    /// The remote endpoint.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    /// Shuts down one or both halves.
    pub fn shutdown_std(&self, how: std::net::Shutdown) -> io::Result<()> {
        self.stream.shutdown(how)
    }

    /// The raw descriptor.
    pub fn as_raw_fd(&self) -> RawFd {
        self.stream.as_raw_fd()
    }
}

/// A TCP listener.
#[derive(Debug)]
pub struct TcpListener {
    listener: StdListener,
    registration: Registration,
    reactor: ReactorHandle,
}

impl TcpListener {
    /// Binds a listener to `addr`.
    pub fn bind(addr: SocketAddr) -> io::Result<Self> {
        let listener = StdListener::bind(addr)?;
        set_nonblocking(listener.as_raw_fd())?;
        let reactor = crate::reactor::handle();
        let registration = reactor.register(listener.as_raw_fd(), Interest::READ)?;
        Ok(Self {
            listener,
            registration,
            reactor,
        })
    }

    /// The bound address; useful when binding port `0`.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Accepts the next connection, waiting for readiness.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        std::future::poll_fn(|cx| self.poll_accept(cx)).await
    }

    fn poll_accept(&self, cx: &mut Context<'_>) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
        loop {
            match self.listener.accept() {
                Ok((stream, addr)) => {
                    // `accept` inherits neither our nonblocking flag nor a
                    // registration, so both must be set up here.
                    set_nonblocking(stream.as_raw_fd())?;
                    stream.set_nodelay(true)?;
                    let registration = self
                        .reactor
                        .register(stream.as_raw_fd(), Interest::BOTH)?;
                    return Poll::Ready(Ok((
                        TcpStream {
                            stream,
                            registration,
                            reactor: self.reactor.clone(),
                        },
                        addr,
                    )));
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    // A listener only ever cares about readability.
                    match wait_ready(&self.registration, &self.reactor, cx, Interest::READ) {
                        Poll::Ready(Ok(_)) => continue,
                        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
    }
}

/// Waits until `registration` reports readiness that `wanted` selects.
///
/// This is the single most delicate function in the networking code. The order
/// of operations is what prevents lost wake-ups and busy loops:
///
/// 1. Consume readiness that already arrived and matches what we want.
/// 2. Set the per-operation interest (narrow it to `wanted` before arming).
/// 3. Publish the waker.
/// 4. Re-arm the fd. `EPOLLONESHOT` means the kernel will not report again
///    until this happens.
/// 5. Re-check readiness: an event may have been delivered between (1) and (4).
///
/// Steps 3 and 4 must be in that order. Arming before publishing the waker
/// leaves a window where an event fires, finds no waker, and is dropped.
///
/// The re-arm condition compares the *interest*, not a bare "is armed" flag. If
/// the fd is currently armed for `READ` and the caller now wants `WRITE`, the
/// registration must be re-armed: the kernel would otherwise report the next
/// `EPOLLIN` and never the `EPOLLOUT` the caller is waiting for. Forgetting this
/// is the bug that makes a load test hang at ~50 000 messages and not before.
///
/// Returns `Ok(readiness)` when a *matching* readiness was observed, `Pending`
/// when the task must wait, and `Err` for real I/O errors.
fn wait_ready(
    registration: &Registration,
    reactor: &ReactorHandle,
    cx: &mut Context<'_>,
    wanted: Interest,
) -> Poll<io::Result<Readiness>> {
    // 1. Anything already buffered? Drain only what we can use, so an unrelated
    //    event (say `writable` while we want `readable`) stays available for
    //    the next operation instead of being thrown away.
    if let Some(ready) = take_matching(registration, wanted) {
        return Poll::Ready(Ok(ready));
    }

    // 2. Narrow the interest *before* arming.
    registration.state().set_interest(wanted);
    // 3. Publish the waker.
    registration.state().set_waker(cx.waker());
    // 4. Arm, unless the kernel is already waiting for exactly this interest.
    if !registration.state().is_armed_for(wanted)
        && let Err(err) = reactor.rearm(registration)
    {
        return Poll::Ready(Err(err));
    }

    // 5. Re-check for the race window.
    if let Some(ready) = take_matching(registration, wanted) {
        return Poll::Ready(Ok(ready));
    }
    Poll::Pending
}

/// Takes the pending readiness if it satisfies `wanted`; otherwise leaves it in
/// place and returns `None`.
fn take_matching(registration: &Registration, wanted: Interest) -> Option<Readiness> {
    let state = registration.state();
    let all = state.peek_ready();
    if !wanted.readable && !wanted.writable {
        // No specific interest: accept a hang-up/error, which are always fatal
        // for the operation.
        if all.closed || all.error {
            return state.take_ready();
        }
        return None;
    }

    let usable = (wanted.readable && all.readable)
        || (wanted.writable && all.writable)
        || all.closed
        || all.error;

    if !usable {
        return None;
    }

    // Consume only the flags we acted on. Keep the other direction for later,
    // unless the connection is gone, in which case nothing will be read again.
    let mut consumed = state.take_ready()?;
    if all.closed || all.error {
        return Some(consumed);
    }
    let leftover = Readiness {
        readable: consumed.readable && !wanted.readable,
        writable: consumed.writable && !wanted.writable,
        closed: consumed.closed,
        error: consumed.error,
    };
    if leftover.any() {
        state.put_back(leftover);
    }
    consumed.readable &= wanted.readable;
    consumed.writable &= wanted.writable;
    Some(consumed)
}

impl AsyncRead for TcpStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        use std::io::Read;
        let this = self.get_mut();
        loop {
            match (&this.stream).read(buf) {
                Ok(n) => return Poll::Ready(Ok(n)),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    match wait_ready(&this.registration, &this.reactor, cx, Interest::READ) {
                        Poll::Ready(Ok(_)) => continue,
                        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        use std::io::Write;
        let this = self.get_mut();
        loop {
            match (&this.stream).write(buf) {
                Ok(n) => return Poll::Ready(Ok(n)),
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    match wait_ready(&this.registration, &this.reactor, cx, Interest::WRITE) {
                        Poll::Ready(Ok(_)) => continue,
                        Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
                Err(err) => return Poll::Ready(Err(err)),
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // TCP has no user-space buffer in this implementation.
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(self.stream.shutdown(std::net::Shutdown::Write))
    }
}
