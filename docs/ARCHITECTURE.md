# Architecture

This document explains how the pieces fit together and, more importantly, **why**
each non-obvious decision was made. If you only read one section, read
[The task state machine](#the-task-state-machine) — it is where most hand-rolled
runtimes are subtly unsound.

---

## 1. The three components

```text
                       ┌──────────────────────────────────────────┐
   user code           │                 executor                 │
   ─────────           │  ┌──────────┐  ┌──────────┐  ┌────────┐  │
   spawn(fut) ────────►│  │ deque 0  │  │ deque 1  │  │deque N │  │
   block_on(fut) ─────►│  └────┬─────┘  └────┬─────┘  └───┬────┘  │
                       │       └──── steal ──┴────────────┘       │
                       │        injector (external spawns)         │
                       └───────────────────┬──────────────────────┘
                                           │ wake()
                                           ▼
                       ┌──────────────────────────────────────────┐
                       │                 reactor                  │
                       │   epoll_wait(timeout = next timer)        │
                       │   ├── readiness ──► wake task             │
                       │   └── timeout   ──► timer wheel ──► wake  │
                       └──────────────────────────────────────────┘
```

There is exactly **one reactor thread** and **N worker threads** per process.
The reactor owns `epoll` and the timer wheel; workers own the task deques. The
only cross-thread traffic is:

* workers → reactor: `epoll_ctl` (register/re-arm) and an `eventfd` poke;
* reactor → workers: `Waker::wake`, which pushes onto the injector;
* timer completions: `Waker::wake` from the reactor thread.

Everything else is thread-local, which is why the hot paths do not touch a
global lock.

---

## 2. The task state machine

**The invariant:** a future is polled by at most one thread at a time.

The tempting implementation is a boolean:

```rust
// WRONG
fn schedule(&self) {
    if !self.queued.swap(true, AcqRel) {
        queue.push(self.clone());
    }
}

fn run(&self) {
    self.queued.store(false, Release);   // ← the bug
    self.future.poll(cx);
}
```

If the future wakes itself during `poll` — and `yield_now` does exactly that —
the boolean flips back to `true`, the task is pushed onto a queue *while the
current worker is still inside `poll`*, and a thief can pick it up and poll the
same future concurrently. That is two `&mut` to the same object: undefined
behaviour, not merely a lost wake-up.

Ember replaces the boolean with four states and `compare_exchange` transitions:

```text
          schedule()                    pop from queue
 ┌──────┐  CAS   ┌───────────┐   CAS    ┌─────────┐
 │ IDLE │───────►│ SCHEDULED │─────────►│ RUNNING │
 └──────┘        └───────────┘          └────┬────┘
    ▲                                        │
    │  poll → Pending, no pending wake       │ wake() during poll
    │  CAS RUNNING → IDLE                    │ CAS RUNNING → NOTIFIED
    └────────────────────────────────────────┤
                                             ▼
                                        ┌──────────┐
                                        │ NOTIFIED │
                                        └────┬─────┘
                                             │ run() exits:
                                             │ CAS NOTIFIED → SCHEDULED
                                             │ re-enqueue
                                             ▼
                                        [queued again]
```

Rules that fall out of this:

| Transition | Who | Why it is safe |
|---|---|---|
| `IDLE → SCHEDULED` | any waker | Only this transition enqueues, so a task is in at most one queue. |
| `SCHEDULED → RUNNING` | the worker that popped it | Exclusive: the task left the queue. |
| `RUNNING → NOTIFIED` | a waker during `poll` | Records the wake without enqueueing a task that is being polled. |
| `NOTIFIED → SCHEDULED` | the poller on exit | Hands the pending wake to the queue. |
| `RUNNING → IDLE` | the poller on exit | Only if no wake arrived (CAS fails otherwise). |

The final `RUNNING → IDLE` CAS is what closes the last race: a wake that arrives
in the window between "poll returned `Pending`" and "we store `IDLE`" either
sees `RUNNING` and sets `NOTIFIED` (which the CAS then detects), or sees `IDLE`
and enqueues. There is no window in which a wake is lost.

`tests/executor.rs::yield_now_lets_other_tasks_run` and the poll-budget test
exercise this path; `cargo miri test` is the real proof.

---

## 3. Scheduling policy

### Why LIFO deques

Each worker pushes and pops at the **back** of its own deque (LIFO). A task that
yields is hot in cache, and running it again immediately is the cheapest thing
the worker can do. LIFO also bounds deque depth for recursive spawning: a task
that spawns a child and awaits it keeps both near the top.

Thieves steal from the **front** (FIFO): the oldest task is the one most likely
to have been enqueued by an external `spawn` and therefore the most valuable to
start.

### Why an injector

`spawn` may be called from any thread, including `main` before any worker is
running. A lock-free `Injector` gives those callers a place to push without
locking a worker's deque. Workers drain the injector only when their own deque
is empty, which keeps external spawn latency low without letting external
traffic starve local work.

### Cooperative preemption

A worker runs up to `COOP_BUDGET = 128` polls before calling
`thread::yield_now()`. Without it, `loop { yield_now().await }` on a LIFO deque
is a livelock: the yielding task is always the next one popped, and no peer ever
sees the rest of the queue.

Real preemption (interrupting running CPU-bound code) needs signals or async
cancellation and is deliberately out of scope. The budget is the honest,
portable approximation.

### Parking

An idle worker:

1. pops its deque,
2. steals from peers,
3. drains the injector,
4. increments `parked`, re-checks `has_work()`, then `park_timeout(50 ms)`.

The re-check closes the lost-wakeup window; the timeout is a belt-and-braces
guard so a missed unpark costs latency, never a deadlock. `notify()` unparks
exactly one worker: waking all of them on every `spawn` is a thundering herd.

---

## 4. The reactor

### One thread, two event sources

`epoll_wait` takes a timeout in milliseconds. The timer wheel already computes
"when is the next deadline?". So the reactor sleeps for
`min(next_timer, 500 ms)` and services both readiness and expiry in one wait.
No second thread, no timerfd, no signalfd.

The 500 ms cap exists so that shutdown and future reconfiguration are not
starved by a long timer. It costs one spurious wake-up per half second while
idle.

### `EPOLLONESHOT` and re-arming

Registrations use `EPOLLONESHOT`: the kernel delivers at most one event per
arming.

* **Level-triggered** would spin: a socket with more buffered data than the task
  consumed stays readable, so `epoll_wait` returns immediately, forever.
* **Edge-triggered with a persistent registration** saves an `epoll_ctl` per
  poll but requires every read loop to drain until `WouldBlock`. A generic
  `AsyncRead` cannot promise that.
* **Oneshot** makes the wait explicit: the task re-arms only after it actually
  observed `WouldBlock`. It costs one `epoll_ctl` per blocked poll and buys
  correctness for arbitrary `AsyncRead` implementations.

### Per-operation interest

A registration stores a single `Interest`, but it is **re-set per operation**.
This is not an optimisation; it is required for correctness:

```text
  task blocked in read()          EPOLONESHOT armed for IN|OUT
        │                                   │
        │                                   ▼
        │                        socket is almost always writable
        │                                   │
        │                        EPOLLOUT fires immediately
        │                                   │
        └───────── one-shot consumed ◄──────┘
                    no EPOLLIN ever delivered
                    → read hangs forever
```

So `wait_ready` narrows the interest to `READ` or `WRITE` before arming, and
`take_matching` returns unused flags to the pending set instead of discarding
them. The ordering inside `wait_ready` — consume, set interest, publish waker,
arm, re-check — is documented at the function because each swap breaks something
different.

### Generational slab keys

`epoll_event.u64` carries a `Key` = `(generation << 32) | index`. When an fd is
closed and its slot reused, a stale event still queued in the kernel carries the
old generation, so the lookup finds the generation mismatch and drops the event
instead of waking the new occupant. A plain `usize` index would cross-wire two
connections — a bug that is rare, timing-dependent, and miserable to debug.

Token layout:

```text
  bit 63        bit 32                          bit 0
 ┌─────┬───────────────────────────┬──────────────────────────┐
 │WAKE │        generation         │          index           │
 └─────┴───────────────────────────┴──────────────────────────┘
   1        31 bits                    32 bits
```

Bit 63 flags the `eventfd` wake token, so it can never collide with a slab key.

### Waking the loop

New registrations and timers can come from any worker. An `eventfd` registered
on the same `epoll` instance is written to (8 bytes) whenever the loop needs to
recompute its timeout. No pipe thread, no polling.

---

## 5. The timer wheel

### Why not a `BinaryHeap`

`BinaryHeap<(Instant, Timer)>` is O(log n) per insert and per pop, O(1) peek.
Two workloads break it:

1. **Cancellation.** `timeout(d, fut)` inside a loop creates and drops a timer
   every iteration. Removing an arbitrary heap element is O(n), or O(log n) with
   an index plus sift chains.
2. **Mass equal deadlines.** 50 000 sockets with the same 30 s timeout do
   50 000 heap operations touching the same cache lines.

### Layout

```text
  level 0: 64 slots ×     1 ms  →  revolution      64 ms
  level 1: 64 slots ×    64 ms  →  revolution    4.1 s
  level 2: 64 slots ×  4.10 s   →  revolution    4.4 min
  level 3: 64 slots ×  4.37 min →  revolution    4.7 h
  level 4: 64 slots ×  4.66 h   →  revolution   12.4 d
  level 5: 64 slots ×  12.4 d   →  revolution    2.2 y
```

A timer is placed at the **coarsest** level whose next revolution still
contains its deadline; its slot is `(deadline >> (6*level)) & 63`. As the clock
advances, the current slot of each level is visited and its timers are
**cascaded** down one level. The final hop is level 0, one millisecond wide.

Properties:

* **Never early.** A timer only fires in level 0, and only on a tick `>=` its
  deadline. Placement rounds the start time *up* and the delay *up* to whole
  milliseconds (`elapsed_ceil`, `div_ceil`) so a 1 ms sleep cannot become 0.2 ms.
* **Bounded lateness.** At most the granularity of the level the timer last
  cascaded from — sub-millisecond for short timers, 64 ms worst case for
  multi-second ones.
* **O(1) insert, O(1) cancel.** Cancel flips a flag; the dead entry is skipped
  when its bucket is processed ("lazy deletion", as in the Linux kernel).
* **Batched expiry.** All timers in a bucket are completed in one pass, so 50 000
  equal deadlines cost one bucket walk.

### The clock

`now_ms` is a `u64` of milliseconds since the wheel's epoch. `advance` walks
tick by tick from `now_ms + 1` to the target, processing each level's slot when
its period boundary is crossed. Walking every millisecond sounds expensive, but
the loop body is a handful of `&`/`==` tests per level and no allocation; for a
500 ms reactor timeout it is 500 cheap iterations. The alternative (jumping
straight to the next populated slot) needs a per-level "next set bit" index and
is a clear follow-up optimisation.

---

## 6. Panic isolation

`Task::run` wraps `poll` in `catch_unwind`. A panicking task:

* does not kill the worker thread,
* does not poison the deques,
* reports the panic message through `JoinHandle::await` as a `JoinError`.

`AssertUnwindSafe` is used deliberately: the future is dropped immediately after
the panic (`future` is not put back), so no half-mutated state is observed by
another poll. This is the same bargain Tokio makes.

---

## 7. Memory ordering notes

| Location | Operation | Ordering | Reason |
|---|---|---|---|
| `Task::state` | all transitions | `AcqRel` / `Acquire` | Publishes the `Scheduled` state before the queue push; the worker's pop must see it. |
| `RegistrationState::armed` | store/load | `Release`/`Acquire` | A waker may run on another core immediately after arming. |
| `TimerWheel::now_ms` | store | `Release` | Readers derive slot indices from it. |
| `TimerWheel::live` | `fetch_add/sub` | `Relaxed` | A counter for introspection and the empty fast path only. |
| `Scheduler::parked` | `fetch_add/sub` | `AcqRel` | Paired with the `has_work` re-check. |
| `Slab` free list | under `Mutex` | — | Not lock-free on purpose: the reactor's register path is cold. |

The deque itself is lock-free; `crossbeam-deque` provides the memory orderings,
including the `Steal::Retry` signal for CAS contention.

---

## 8. What would change at production scale

* **Per-core reactors.** One `epoll` per worker (like `glommio`/`monoio`) removes
  the reactor bottleneck. Requires an fd→reactor sharding policy.
* **`io_uring`.** Replaces both `epoll` and the read/write syscalls; changes the
  completion model from readiness to completion, which removes the re-arm dance
  entirely.
* **True preemption.** A signal-based or `io_uring`-based cancellation path.
* **`iovec` / `sendmsg`.** `readv`/`writev` batching for vectored I/O.
* **NUMA-aware deques.** Pin workers and allocate their deques per node.
