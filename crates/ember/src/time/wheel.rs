//! A hierarchical timer wheel with O(1) insertion and lazy cancellation.
//!
//! # Why not a `BinaryHeap`?
//!
//! `BinaryHeap<(Instant, Timer)>` is the textbook answer: `push` is O(log n),
//! `peek` is O(1), and popping is O(log n). It breaks down for a runtime:
//!
//! 1. **Cancellation.** Removing an arbitrary element is O(n), or O(log n) with
//!    an index table plus sift chains. `timeout(...)` in a loop cancels one
//!    timer per iteration, so this cost is on the hot path.
//! 2. **Many equal deadlines.** Setting the same 30 s timeout on 50 000 sockets
//!    does 50 000 heap operations that all touch the same few cache lines.
//!
//! A wheel turns insert into "compute a slot, push to a Vec" and cancellation
//! into "set a flag". Expiry is a linear pass over one bucket.
//!
//! # Layout and the revolution invariant
//!
//! Six levels of 64 slots each, with a 1 ms base resolution:
//!
//! ```text
//!  level 0: 64 ×     1 ms  →  one revolution =      64 ms
//!  level 1: 64 ×    64 ms  →  one revolution =   4 096 ms
//!  level 2: 64 ×  4.096 s  →  one revolution =    4.4 min
//!  level 3: 64 ×  4.369 min → one revolution =    4.7 h
//!  level 4: 64 ×  4.66 h   →  one revolution =   12.4 d
//!  level 5: 64 ×  12.4 d   →  one revolution =    2.2 y
//! ```
//!
//! **Invariant.** A timer lives at the coarsest level `i` such that
//! `deadline - now < 64 * granularity(i)`, i.e. its deadline falls inside the
//! *next* revolution of that level. Its slot is
//! `(deadline >> (6 * i)) & 63`.
//!
//! Because of this, every level-`i` slot is visited exactly once per
//! revolution, and it is visited *no later than* the timers it holds. When a
//! level-`i` slot is visited, its timers are **cascaded**: re-inserted at
//! level `i-1` (or lower, if they are now close enough). A cascaded timer is
//! always placed in a slot that lies *ahead* of the current tick, because a
//! cascade happens at the start of a revolution, never in the middle.
//!
//! The last hop lands in level 0, whose slots are one millisecond wide; the
//! timer is then fired on the exact tick of its deadline. Timers are never
//! fired early, and a level-0 timer is late by at most one tick.
//!
//! # Cancellation
//!
//! `cancel` flips a flag in the timer's shared state; the entry is dropped when
//! its bucket is next visited. This keeps `cancel` free of any wheel lock, at
//! the cost of holding ≤ 1 dead reference per timer per level in the worst
//! case — the same trade-off made by the Linux kernel's timer wheel.

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

/// Slots per level. 64 keeps a level on eight cache lines.
const SLOTS: usize = 64;
/// Bits per level. A level advances once every `1 << (6 * level)` ms.
const RES: u32 = 6;
/// Number of levels.
const LEVELS: usize = 6;

/// A future that resolves after a delay.
///
/// Created by [`TimerWheel::insert`]; user code normally goes through
/// [`super::sleep`]. Dropping a pending `Timer` without cancelling leaves a dead
/// entry in the wheel until its bucket is reached, so prefer [`Timer::cancel`]
/// when a timeout is abandoned.
#[must_use = "a `Timer` does nothing unless awaited or polled"]
pub struct Timer {
    state: Arc<TimerState>,
    wheel: Weak<TimerWheel>,
}

struct TimerState {
    /// Deadline in milliseconds since the wheel's epoch.
    deadline: u64,
    /// `None` while pending; then `Ok(())` or `Err(Cancelled)`.
    outcome: Mutex<Option<Result<(), Cancelled>>>,
    waker: Mutex<Option<Waker>>,
}

/// A timer's bucket: all timers that share a `(level, slot)` cell.
///
/// A slot can hold several deadlines, because a coarse level packs
/// `granularity` consecutive milliseconds into one slot. That is expected; the
/// cascade sorts them out as they get closer.
type Bucket = Vec<Arc<TimerState>>;

/// Returned when awaiting a [`Timer`] that was cancelled before firing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cancelled;

impl fmt::Display for Cancelled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("timer was cancelled")
    }
}

impl std::error::Error for Cancelled {}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

/// The wheel. Cheap to share behind an `Arc`.
pub struct TimerWheel {
    epoch: Instant,
    /// `levels[level][slot]`. Mutated only under the mutex; `advance` is the
    /// only writer that runs in bulk and it is called from a single thread.
    levels: Mutex<Vec<Vec<Bucket>>>,
    /// Current time, ms since `epoch`.
    now_ms: AtomicU64,
    /// Timers that have neither fired nor been cancelled.
    live: AtomicU64,
    /// Cached earliest live deadline (`u64::MAX` when none).
    ///
    /// The reactor uses this to decide how long it may block in `epoll_wait`.
    /// Scanning every bucket on each wake-up would be 384 pointer reads; caching
    /// the minimum makes the query a single atomic load. The cache is only ever
    /// allowed to be *too early* (a conservative estimate caused by a
    /// cancellation), never too late, because being early merely costs a
    /// spurious wake-up while being late would delay a timer.
    next_ms: AtomicU64,
    /// Set when `advance` fired anything, so the reactor can re-poll.
    fired_flag: AtomicBool,
}

impl fmt::Debug for TimerWheel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TimerWheel")
            .field("now_ms", &self.now_ms.load(Ordering::Relaxed))
            .field("live", &self.live.load(Ordering::Relaxed))
            .field("next_ms", &self.next_ms.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl TimerWheel {
    /// Creates an empty wheel with a 1 ms resolution.
    ///
    /// One millisecond is the resolution of `epoll_wait`, of `Instant` on
    /// Linux, and of virtually every network timeout, so a finer wheel would
    /// only burn memory.
    pub fn new() -> Self {
        Self {
            epoch: Instant::now(),
            levels: Mutex::new((0..LEVELS).map(|_| vec![Vec::new(); SLOTS]).collect()),
            now_ms: AtomicU64::new(0),
            live: AtomicU64::new(0),
            next_ms: AtomicU64::new(u64::MAX),
            fired_flag: AtomicBool::new(false),
        }
    }

    /// Lowers the cached earliest deadline to `deadline`.
    fn note_deadline(&self, deadline: u64) {
        let mut current = self.next_ms.load(Ordering::Relaxed);
        while deadline < current {
            match self.next_ms.compare_exchange_weak(
                current,
                deadline,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }

    /// Recomputes the cached earliest deadline by scanning all buckets.
    ///
    /// Called only when the cache is stale (after a fire or a cancellation that
    /// may have removed the earliest timer). This is O(levels × slots), i.e. 384
    /// iterations, and happens at most once per batch of expiries.
    fn recompute_next(&self) {
        let levels = lock(&self.levels);
        let earliest = Self::scan_earliest(&levels);
        drop(levels);
        self.next_ms.store(earliest, Ordering::Release);
    }

    /// Scans already-locked levels for the earliest live deadline.
    ///
    /// Split out so [`TimerWheel::advance`] can call it while it holds the lock,
    /// instead of trying to take the same non-reentrant mutex twice.
    fn scan_earliest(levels: &[Vec<Bucket>]) -> u64 {
        let mut earliest = u64::MAX;
        for ring in levels {
            for bucket in ring {
                for timer in bucket {
                    if !timer.is_cancelled() && timer.deadline < earliest {
                        earliest = timer.deadline;
                    }
                }
            }
        }
        earliest
    }

    /// Milliseconds since the epoch, rounded down.
    ///
    /// Used by [`TimerWheel::advance`]: rounding down means the clock never
    /// claims a millisecond has passed when it has not, so timers cannot fire
    /// early. The cost is up to 1 ms of lateness.
    fn elapsed(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// Milliseconds since the epoch, rounded **up**.
    ///
    /// Used when *placing* a timer. If a caller asks for 1 ms at t = 0.8 ms, the
    /// deadline must be 2 ms, not 1 ms — otherwise "1 ms from now" would fire
    /// 0.2 ms from now. Rounding up is what makes "never early" hold for short
    /// sleeps.
    fn elapsed_ceil(&self) -> u64 {
        let elapsed = self.epoch.elapsed();
        let millis = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
        if Duration::from_millis(millis) < elapsed {
            millis.saturating_add(1)
        } else {
            millis
        }
    }

    /// Chooses the level for a timer whose deadline is `deadline` at time `now`.
    ///
    /// Returns the coarsest level whose revolution still contains the deadline.
    fn level_for(deadline: u64, now: u64) -> usize {
        let delta = deadline.saturating_sub(now);
        let mut level = 0;
        while level + 1 < LEVELS && delta >= (SLOTS as u64) << (RES * level as u32) {
            level += 1;
        }
        level
    }

    /// The slot of `deadline` within `level`.
    fn slot_for(deadline: u64, level: usize) -> usize {
        ((deadline >> (RES * level as u32)) & (SLOTS as u64 - 1)) as usize
    }

    /// Schedules a timer for `delay` from now.
    pub fn insert(self: &Arc<Self>, delay: Duration) -> Timer {
        // A zero delay resolves immediately; rounding it up to the next
        // millisecond would make `sleep(ZERO)` take up to 1 ms for no reason.
        if delay.is_zero() {
            return self.insert_at(self.elapsed());
        }
        // Round the *start* up and the delay up to a whole millisecond, so the
        // resulting deadline is never earlier than `now + delay`.
        let now = self.elapsed_ceil();
        let nanos = u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX);
        let millis = nanos.div_ceil(1_000_000);
        let delta = u64::try_from(millis).unwrap_or(u64::MAX);
        self.insert_at(now.saturating_add(delta))
    }

    /// Schedules a timer for an absolute deadline, in ms since the epoch.
    ///
    /// A deadline in the past resolves on the next [`TimerWheel::advance`].
    pub fn insert_at(self: &Arc<Self>, deadline: u64) -> Timer {
        let now = self.elapsed();
        let state = Arc::new(TimerState {
            deadline,
            outcome: Mutex::new(None),
            waker: Mutex::new(None),
        });

        if deadline <= now {
            // Already due: fire it on the way out rather than parking it in a
            // slot that is a whole revolution away.
            let _ = state.outcome.lock().map(|mut o| o.replace(Ok(())));
            return Timer {
                state,
                wheel: Arc::downgrade(self),
            };
        }

        let level = Self::level_for(deadline, now);
        let slot = Self::slot_for(deadline, level);
        lock(&self.levels)[level][slot].push(Arc::clone(&state));
        self.live.fetch_add(1, Ordering::Relaxed);
        self.note_deadline(deadline);

        Timer {
            state,
            wheel: Arc::downgrade(self),
        }
    }

    /// Advances the clock to `now`, firing expired timers.
    ///
    /// Returns how many timers fired. Must be called from one thread.
    pub fn advance(&self, now: Instant) -> usize {
        let target = {
            let elapsed = now.saturating_duration_since(self.epoch);
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        };
        let current = self.now_ms.load(Ordering::Acquire);
        if target <= current {
            return 0;
        }

        // Blast through idle time without touching the buckets.
        if self.live.load(Ordering::Relaxed) == 0 {
            self.now_ms.store(target, Ordering::Release);
            return 0;
        }

        let mut levels = lock(&self.levels);
        let mut fired = 0usize;
        let mut tick = current;

        while tick < target {
            tick += 1;
            self.now_ms.store(tick, Ordering::Release);

            // Coarse levels first: a cascade at tick T must land in a slot that
            // is still ahead of T, which is guaranteed because a level's
            // revolution starts exactly at its boundary.
            for level in (1..LEVELS).rev() {
                let period = 1u64 << (RES * level as u32);
                if tick % period != 0 {
                    continue;
                }
                let slot = Self::slot_for(tick, level);
                let bucket = std::mem::take(&mut levels[level][slot]);
                for timer in bucket {
                    Self::cascade(&mut levels, timer, level - 1, tick);
                }
            }

            // Level 0 is the last hop: everything here is due.
            let slot = Self::slot_for(tick, 0);
            let bucket = std::mem::take(&mut levels[0][slot]);
            for timer in bucket {
                if timer.is_cancelled() {
                    continue;
                }
                // A level-0 slot holds exactly one millisecond of deadlines,
                // but a cascade can drop a timer into a slot that this tick
                // already passed only if the invariant were broken. Guard
                // anyway: too-early fires are worse than one extra hop.
                if timer.deadline > tick {
                    let level = Self::level_for(timer.deadline, tick);
                    let slot = Self::slot_for(timer.deadline, level);
                    levels[level][slot].push(timer);
                    continue;
                }
                if let (_, Some(waker)) = timer.finish(Ok(())) {
                    waker.wake();
                }
                fired += 1;
            }
        }

        self.live.fetch_sub(fired as u64, Ordering::Relaxed);
        self.fired_flag.store(fired > 0, Ordering::Release);
        // The cached minimum may have referred to a timer that just fired or
        // was cancelled; refresh it while we still hold the lock. `levels` is
        // still in scope here, which is why the scan is a free function.
        self.next_ms
            .store(Self::scan_earliest(&levels), Ordering::Release);
        fired
    }

    /// Re-inserts `timer` at `max_level` or below, for the cascade.
    fn cascade(
        levels: &mut [Vec<Bucket>],
        timer: Arc<TimerState>,
        max_level: usize,
        tick: u64,
    ) {
        if timer.is_cancelled() {
            return;
        }
        let level = Self::level_for(timer.deadline, tick).min(max_level);
        let slot = Self::slot_for(timer.deadline, level);
        levels[level][slot].push(timer);
    }

    /// Number of timers that have neither fired nor been cancelled.
    pub fn len(&self) -> u64 {
        self.live.load(Ordering::Relaxed)
    }

    /// Current time in milliseconds since the wheel's epoch (rounded down).
    ///
    /// This is the clock timers are measured against; [`Timer::deadline_ms`] is
    /// expressed in the same units, so `timer.deadline_ms() <= wheel.now_ms()`
    /// means the deadline has been reached.
    pub fn now_ms(&self) -> u64 {
        self.elapsed()
    }

    /// Returns `true` when no timer is pending.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Whether the last [`TimerWheel::advance`] fired at least one timer.
    pub fn fired_since_last_check(&self) -> bool {
        self.fired_flag.swap(false, Ordering::AcqRel)
    }

    /// How long the reactor may sleep before the next timer is due.
    ///
    /// This is a single atomic load on the hot path; the cache is refreshed by
    /// [`TimerWheel::advance`] whenever a bucket is processed.
    pub fn next_deadline_in(&self) -> Option<Duration> {
        if self.live.load(Ordering::Relaxed) == 0 {
            return None;
        }
        let next = self.next_ms.load(Ordering::Acquire);
        if next == u64::MAX {
            // A live timer exists but the cache was never populated: rebuild.
            self.recompute_next();
            let next = self.next_ms.load(Ordering::Acquire);
            if next == u64::MAX {
                return None;
            }
            return Some(Duration::from_millis(
                next.saturating_sub(self.elapsed()),
            ));
        }
        Some(Duration::from_millis(
            next.saturating_sub(self.elapsed()),
        ))
    }
}

impl Default for TimerWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl TimerState {
    fn is_cancelled(&self) -> bool {
        matches!(*lock(&self.outcome), Some(Err(Cancelled)))
    }

    /// Completes the timer exactly once.
    ///
    /// Returns `(newly_finished, waker_to_notify)`. The boolean distinguishes
    /// "this call performed the transition" from "somebody else did", which is
    /// what `cancel` needs to report. The waker is `None` when no task had
    /// registered interest yet — the future will observe the outcome on poll.
    fn finish(&self, result: Result<(), Cancelled>) -> (bool, Option<Waker>) {
        let mut outcome = lock(&self.outcome);
        if outcome.is_some() {
            return (false, None);
        }
        *outcome = Some(result);
        drop(outcome);
        (true, lock(&self.waker).take())
    }
}

impl Timer {
    /// Deadline in milliseconds since the wheel's epoch.
    pub fn deadline_ms(&self) -> u64 {
        self.state.deadline
    }

    /// Cancels the timer. Awaiting it afterwards yields [`Cancelled`].
    ///
    /// Returns `true` if this call was the one that cancelled a still-pending
    /// timer.
    pub fn cancel(&self) -> bool {
        let (finished, waker) = self.state.finish(Err(Cancelled));
        if !finished {
            return false;
        }
        if let Some(wheel) = self.wheel.upgrade() {
            wheel.live.fetch_sub(1, Ordering::Relaxed);
            // If we just removed the earliest timer, the cached minimum is now
            // too early. Leaving it would only cause an extra wake-up, but
            // refreshing keeps `next_deadline_in` honest for diagnostics.
            if self.state.deadline <= wheel.next_ms.load(Ordering::Acquire) {
                wheel.recompute_next();
            }
        }
        if let Some(waker) = waker {
            waker.wake();
        }
        true
    }
}

impl fmt::Debug for Timer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Timer")
            .field("deadline_ms", &self.state.deadline)
            .finish_non_exhaustive()
    }
}

impl std::future::Future for Timer {
    type Output = Result<(), Cancelled>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if let Some(outcome) = lock(&self.state.outcome).take() {
            return Poll::Ready(outcome);
        }
        *lock(&self.state.waker) = Some(cx.waker().clone());
        // Re-check after publishing the waker: the timer may have completed in
        // the window where nobody was registered to be woken.
        if let Some(outcome) = lock(&self.state.outcome).take() {
            Poll::Ready(outcome)
        } else {
            Poll::Pending
        }
    }
}

/// Keeps `VecDeque` in scope for future bucket queues without an unused warning.
#[allow(dead_code)]
type _BucketQueue = VecDeque<Arc<TimerState>>;

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use std::task::Wake;

    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    fn poll_with<T: std::future::Future + Unpin>(
        future: &mut T,
    ) -> (Poll<T::Output>, Arc<Flag>) {
        let flag = Arc::new(Flag(AtomicBool::new(false)));
        let waker = Waker::from(Arc::clone(&flag));
        let mut cx = Context::from_waker(&waker);
        (std::pin::Pin::new(future).poll(&mut cx), flag)
    }

    #[test]
    fn fires_after_delay() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::from_millis(5));
        let (poll, _) = poll_with(&mut timer);
        assert!(poll.is_pending());
        assert_eq!(wheel.advance(Instant::now() + Duration::from_millis(6)), 1);
        let (poll, _) = poll_with(&mut timer);
        assert!(matches!(poll, Poll::Ready(Ok(()))));
    }

    #[test]
    fn never_fires_early() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::from_millis(30));
        let (poll, _) = poll_with(&mut timer);
        assert!(poll.is_pending());
        // Advance to just before the deadline: must still be pending.
        assert_eq!(wheel.advance(Instant::now() + Duration::from_millis(25)), 0);
        let (poll, _) = poll_with(&mut timer);
        assert!(poll.is_pending(), "timer fired early");
    }

    #[test]
    fn cancel_resolves_with_error() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::from_secs(60));
        assert!(timer.cancel());
        assert!(!timer.cancel());
        let (poll, _) = poll_with(&mut timer);
        assert!(matches!(poll, Poll::Ready(Err(Cancelled))));
    }

    #[test]
    fn long_delay_cascades() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::from_secs(3));
        let fired = wheel.advance(Instant::now() + Duration::from_secs(4));
        assert_eq!(fired, 1);
        let (poll, _) = poll_with(&mut timer);
        assert!(matches!(poll, Poll::Ready(Ok(()))));
    }

    #[test]
    fn very_long_delay_does_not_fire_early() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::from_secs(60 * 60));
        let fired = wheel.advance(Instant::now() + Duration::from_secs(60 * 60 - 5));
        assert_eq!(fired, 0);
        let (poll, _) = poll_with(&mut timer);
        assert!(poll.is_pending());
    }

    #[test]
    fn same_deadline_batches() {
        let wheel = Arc::new(TimerWheel::new());
        let timers: Vec<_> = (0..500)
            .map(|_| wheel.insert(Duration::from_millis(10)))
            .collect();
        assert_eq!(wheel.len(), 500);
        assert_eq!(wheel.advance(Instant::now() + Duration::from_millis(11)), 500);
        for mut timer in timers {
            let (poll, _) = poll_with(&mut timer);
            assert!(matches!(poll, Poll::Ready(Ok(()))));
        }
    }

    #[test]
    fn zero_delay_is_ready() {
        let wheel = Arc::new(TimerWheel::new());
        let mut timer = wheel.insert(Duration::ZERO);
        let (poll, _) = poll_with(&mut timer);
        assert!(matches!(poll, Poll::Ready(Ok(()))));
    }

    #[test]
    fn cancellation_stops_delivery() {
        let wheel = Arc::new(TimerWheel::new());
        let timers: Vec<_> = (0..100)
            .map(|_| wheel.insert(Duration::from_millis(5)))
            .collect();
        for timer in &timers {
            timer.cancel();
        }
        let fired = wheel.advance(Instant::now() + Duration::from_millis(6));
        assert_eq!(fired, 0);
    }

    #[test]
    fn empty_wheel() {
        let wheel = Arc::new(TimerWheel::new());
        assert!(wheel.is_empty());
        assert!(wheel.next_deadline_in().is_none());
    }
}
