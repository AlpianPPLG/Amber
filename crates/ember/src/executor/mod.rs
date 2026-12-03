//! The executor: task representation and the work-stealing scheduler.
//!
//! ```text
//!   spawn(future) ──► Task::new ──► scheduler::push ──► [injector]
//!                        │                                  │
//!                        ▼                                  ▼
//!                   JoinHandle                       worker deque
//!                   (await later)                          │
//!                                                          ▼
//!                                            run() ──► poll ──► waker
//!                                                          │
//!                                                          └──► push again
//! ```
//!
//! Start with [`task`] to understand the wake protocol, then [`scheduler`] for
//! the queueing policy.

pub(crate) mod scheduler;
pub mod task;

pub use task::{JoinError, JoinHandle};
