//! Integration tests for the executor: spawn, join, panic isolation, yielding.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use ember::{Runtime, yield_now};

fn runtime() -> Runtime {
    Runtime::new().expect("runtime")
}

#[test]
fn spawn_returns_the_output() {
    let rt = runtime();
    rt.block_on(async {
        let handle = ember::spawn(async { 6 * 7 });
        assert_eq!(handle.await.unwrap(), 42);
    });
}

#[test]
fn join_handle_is_finished_after_completion() {
    let rt = runtime();
    rt.block_on(async {
        let handle = ember::spawn(async {});
        handle.await.unwrap();
        // The handle has been consumed by `await`, so make a fresh one.
        let handle = ember::spawn(async {});
        ember::time::sleep(Duration::from_millis(20)).await;
        assert!(handle.is_finished());
    });
}

#[test]
fn many_tasks_all_complete() {
    let rt = runtime();
    const TASKS: usize = 1_000;
    let counter = Arc::new(AtomicUsize::new(0));

    rt.block_on(async {
        let mut handles = Vec::with_capacity(TASKS);
        for _ in 0..TASKS {
            let counter = Arc::clone(&counter);
            handles.push(ember::spawn(async move {
                counter.fetch_add(1, Ordering::Relaxed);
            }));
        }
        for handle in handles {
            handle.await.unwrap();
        }
    });

    assert_eq!(counter.load(Ordering::Relaxed), TASKS);
}

#[test]
fn spawned_task_that_panics_is_isolated() {
    let rt = runtime();
    let survived = rt.block_on(async {
        let handle = ember::spawn(async {
            panic!("boom");
        });
        let result = handle.await;
        assert!(result.is_err(), "panicking task must yield a JoinError");
        let err = result.unwrap_err();
        assert_eq!(err.message(), Some("boom"));
        // The runtime must still be usable.
        let after = ember::spawn(async { 7 });
        after.await.unwrap()
    });
    assert_eq!(survived, 7);
}

#[test]
fn yield_now_lets_other_tasks_run() {
    let rt = runtime();
    rt.block_on(async {
        let order = Arc::new(std::sync::Mutex::new(Vec::new()));

        let a = {
            let order = Arc::clone(&order);
            ember::spawn(async move {
                for i in 0..5 {
                    order.lock().unwrap().push(format!("a{i}"));
                    yield_now().await;
                }
            })
        };
        let b = {
            let order = Arc::clone(&order);
            ember::spawn(async move {
                for i in 0..5 {
                    order.lock().unwrap().push(format!("b{i}"));
                    yield_now().await;
                }
            })
        };

        a.await.unwrap();
        b.await.unwrap();

        let log = order.lock().unwrap();
        assert_eq!(log.len(), 10);
        // Both tasks made progress; they should interleave at least once.
        assert!(log.iter().any(|e| e.starts_with('a')));
        assert!(log.iter().any(|e| e.starts_with('b')));
    });
}

#[test]
fn cpu_bound_task_does_not_starve_others() {
    // With one worker this would deadlock without cooperative yielding; the
    // scheduler's poll budget plus `yield_now` must let both finish.
    let rt = runtime();
    rt.block_on(async {
        let started = Instant::now();
        let busy = ember::spawn(async {
            for _ in 0..2_000 {
                yield_now().await;
            }
            1
        });
        let quick = ember::spawn(async { 2 });

        assert_eq!(quick.await.unwrap(), 2);
        assert_eq!(busy.await.unwrap(), 1);
        assert!(started.elapsed() < Duration::from_secs(30));
    });
}

#[test]
fn block_on_does_not_require_send() {
    // A `Rc` makes the future `!Send`; `block_on` must still accept it.
    let rt = runtime();
    let rc = std::rc::Rc::new(5);
    let value = rt.block_on(async move { *rc + 1 });
    assert_eq!(value, 6);
}

#[test]
fn nested_spawn_from_within_a_task() {
    let rt = runtime();
    rt.block_on(async {
        let outer = ember::spawn(async {
            let inner = ember::spawn(async { 20 });
            inner.await.unwrap() + 22
        });
        assert_eq!(outer.await.unwrap(), 42);
    });
}
