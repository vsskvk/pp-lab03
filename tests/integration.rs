use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use pp_lab::{
    condvar::Condvar, latch::Latch, mutex::Mutex, queue::BoundedQueue, scenarios,
    semaphore::Semaphore,
};

#[test]
fn condition_variable_notifies_one_then_all() {
    let mutex = Mutex::new(());
    let condvar = Condvar::new();
    let entered = AtomicUsize::new(0);
    let returned = AtomicUsize::new(0);
    thread::scope(|scope| {
        let work = || {
            let guard = mutex.lock();
            entered.fetch_add(1, Ordering::Release);
            let _guard = condvar.wait(guard);
            returned.fetch_add(1, Ordering::Release);
        };
        let a = scope.spawn(work);
        let b = scope.spawn(work);
        while entered.load(Ordering::Acquire) != 2 {
            thread::yield_now();
        }
        drop(mutex.lock());
        condvar.notify_one();
        let limit = Instant::now() + Duration::from_secs(3);
        while returned.load(Ordering::Acquire) == 0 && Instant::now() < limit {
            thread::yield_now();
        }
        let after_one = returned.load(Ordering::Acquire);
        condvar.notify_all();
        a.join().unwrap();
        b.join().unwrap();
        assert_eq!(after_one, 1);
        assert_eq!(returned.load(Ordering::Acquire), 2);
    });
}

#[test]
fn semaphore_keeps_the_permit_limit() {
    let semaphore = Semaphore::new(0);
    assert!(!semaphore.try_acquire());
    semaphore.release(2);
    assert!(semaphore.try_acquire());
    assert!(semaphore.try_acquire());
    assert!(!semaphore.try_acquire());
    for permits in [1, 2, 3, 8] {
        let result = scenarios::semaphore(8, permits, 1200).unwrap();
        assert_eq!(result.total, result.expected);
        assert!((1..=permits).contains(&result.max_inside));
    }
}

#[test]
fn barrier_reuses_phases_and_selects_one_leader() {
    for threads in [1, 2, 4, 8, 16] {
        let result = scenarios::barrier(threads, 350).unwrap();
        assert_eq!(result.leaders, 350);
        assert_eq!(result.violations, 0);
    }
}

#[test]
fn latch_opens_only_at_zero() {
    let latch = Latch::new(3);
    latch.count_down(2);
    assert!(!latch.try_wait());
    latch.count_down(1);
    latch.wait();
    assert!(latch.try_wait());
    Latch::new(0).wait();

    let result = scenarios::latch(12).unwrap();
    assert_eq!(result.completed, 12);
    assert_eq!(result.premature, 0);
}

#[test]
fn queue_closes_and_drains_in_fifo_order() {
    let queue = BoundedQueue::new(2);
    assert_eq!(queue.push(10), Ok(()));
    assert_eq!(queue.push(20), Ok(()));
    queue.close();
    assert_eq!(queue.push(30), Err(30));
    assert_eq!(queue.pop(), Some(10));
    assert_eq!(queue.pop(), Some(20));
    assert_eq!(queue.pop(), None);
}

#[test]
fn queue_handles_contention_and_spurious_notifications() {
    for (producers, consumers, capacity) in [(1, 1, 1), (8, 1, 2), (1, 8, 16), (4, 4, 64)] {
        let result = scenarios::queue(producers, consumers, 800, capacity, false).unwrap();
        assert_eq!(result.produced, producers as u64 * 800);
        assert_eq!(result.produced, result.consumed);
        assert_eq!(result.sum, result.expected_sum);
    }

    let storm = scenarios::queue(1, 8, 2000, 1, true).unwrap();
    assert!(storm.notifications > 0);
    assert_eq!(storm.consumed, 2000);
    assert_eq!(storm.sum, storm.expected_sum);
}
