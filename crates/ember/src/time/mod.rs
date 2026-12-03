//! Time: sleeps, timeouts, and the wheel that drives them.
//!
//! The reactor owns one [`wheel::TimerWheel`]; `sleep` and `timeout` register
//! with it through the reactor's handle. The module is public because the wheel
//! is the most interesting data structure in the crate and is worth being able
//! to poke at directly (and because the benchmarks need it).
//!
//! ```no_run
//! # use std::sync::Arc;
//! # use std::time::{Duration, Instant};
//! # use ember::time::wheel::TimerWheel;
//! let wheel = Arc::new(TimerWheel::new());
//! let timer = wheel.insert(Duration::from_millis(10));
//!
//! // Drive the wheel the way the reactor does: sleep until the next deadline,
//! // then advance the clock so due timers fire.
//! loop {
//!     let wait = wheel
//!         .next_deadline_in()
//!         .unwrap_or(Duration::from_millis(1))
//!         .clamp(Duration::from_micros(100), Duration::from_millis(500));
//!     std::thread::sleep(wait);
//!     wheel.advance(Instant::now());
//!     if timer.deadline_ms() <= wheel.now_ms() {
//!         break;
//!     }
//! }
//! ```

pub mod wheel;

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

pub use wheel::Cancelled;

/// Waits for `duration` to elapse.
///
/// # Panics
///
/// Panics if called outside of an [`ember::Runtime`](crate::Runtime).
///
/// # Example
///
/// ```no_run
/// # use std::time::{Duration, Instant};
/// # use ember::Runtime;
/// # let rt = Runtime::new().unwrap();
/// rt.block_on(async {
///     let start = Instant::now();
///     ember::time::sleep(Duration::from_millis(50)).await;
///     assert!(start.elapsed() >= Duration::from_millis(50));
/// });
/// ```
pub fn sleep(duration: Duration) -> Sleep {
    Sleep {
        timer: crate::reactor::handle().timer(duration),
    }
}

/// Future returned by [`sleep`].
#[must_use = "futures do nothing unless awaited"]
pub struct Sleep {
    timer: wheel::Timer,
}

impl Sleep {
    /// Cancels the sleep; polling afterwards returns immediately.
    pub fn reset(self: Pin<&mut Self>, duration: Duration) {
        self.get_mut().timer = crate::reactor::handle().timer(duration);
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        match Pin::new(&mut self.timer).poll(cx) {
            // A cancelled sleep is treated as elapsed; `Sleep` has no way to be
            // cancelled by the user other than `reset`.
            Poll::Ready(_) => Poll::Ready(()),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl std::fmt::Debug for Sleep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sleep").field("timer", &self.timer).finish()
    }
}

/// Runs `future` with a deadline; returns `None` if the deadline wins.
///
/// When `future` finishes first the timer is **cancelled**, not merely dropped.
/// This matters enormously: a dropped timer stays in its wheel bucket until the
/// bucket is reached, so a loop like
///
/// ```ignore
/// for _ in 0..100_000 {
///     timeout(Duration::from_secs(30), read()).await;
/// }
/// ```
///
/// would otherwise park 100 000 dead timers in the wheel and turn every reactor
/// pass into an O(n) scan. That is exactly the bug this function used to have.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Option<F::Output> {
    let timer = crate::reactor::handle().timer(duration);
    let mut future = std::pin::pin!(future);
    let mut timer = std::pin::pin!(timer);

    let result = std::future::poll_fn(|cx| {
        // Poll the work first: a ready result should win over an expired timer.
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Some(output));
        }
        match timer.as_mut().poll(cx) {
            Poll::Ready(_) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    })
    .await;

    // Release the wheel slot eagerly. Without this the timer lives on as a
    // "cancelled" entry until its bucket is processed, which is unbounded
    // memory growth for a hot `timeout` loop.
    timer.cancel();
    result
}
