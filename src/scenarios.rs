use std::hint::spin_loop;
use std::io;
use std::sync::atomic::{AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use crate::{
    barrier::Barrier, latch::Latch, mutex::Mutex, queue::BoundedQueue, semaphore::Semaphore,
};

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn operations(threads: usize, iterations: u64) -> io::Result<u64> {
    (threads as u64)
        .checked_mul(iterations)
        .ok_or_else(|| invalid("слишком много операций"))
}

fn parallel(size: usize, work: impl Fn(usize) + Sync) -> io::Result<Duration> {
    const WAIT: u8 = 0;
    const START: u8 = 1;
    const ABORT: u8 = 2;

    let start = AtomicU8::new(WAIT);
    thread::scope(|scope| {
        let mut threads = Vec::new();
        let mut result = Ok(());
        for index in 0..size {
            let start = &start;
            let work = &work;
            match thread::Builder::new().spawn_scoped(scope, move || {
                loop {
                    match start.load(Ordering::Acquire) {
                        START => break,
                        ABORT => return,
                        _ => thread::yield_now(),
                    }
                }
                work(index);
            }) {
                Ok(thread) => threads.push(thread),
                Err(error) => {
                    result = Err(error);
                    break;
                }
            }
        }
        let started = Instant::now();
        start.store(
            if result.is_ok() { START } else { ABORT },
            Ordering::Release,
        );
        for thread in threads {
            thread.join().expect("сбой рабочего потока");
        }
        result.map(|()| started.elapsed())
    })
}

pub struct SemaphoreResult {
    pub total: u64,
    pub expected: u64,
    pub max_inside: usize,
}

pub fn semaphore(threads: usize, permits: usize, iterations: u64) -> io::Result<SemaphoreResult> {
    let expected = operations(threads, iterations)?;
    if permits == 0 && expected != 0 {
        return Err(invalid(
            "для выполнения работы нужно хотя бы одно разрешение",
        ));
    }
    let semaphore = Semaphore::new(permits);
    let active = AtomicUsize::new(0);
    let max_inside = AtomicUsize::new(0);
    let total = AtomicU64::new(0);

    parallel(threads, |_| {
        for _ in 0..iterations {
            semaphore.acquire();
            let inside = active.fetch_add(1, Ordering::Relaxed) + 1;
            if inside > max_inside.load(Ordering::Relaxed) {
                max_inside.fetch_max(inside, Ordering::Relaxed);
            }
            total.fetch_add(1, Ordering::Relaxed);
            spin_loop();
            active.fetch_sub(1, Ordering::Relaxed);
            semaphore.release(1);
        }
    })?;

    Ok(SemaphoreResult {
        total: total.load(Ordering::Relaxed),
        expected,
        max_inside: max_inside.load(Ordering::Relaxed),
    })
}

pub struct BarrierResult {
    pub leaders: u64,
    pub violations: u64,
}

pub fn barrier(threads: usize, rounds: u64) -> io::Result<BarrierResult> {
    if threads == 0 {
        return Err(invalid("барьеру нужен хотя бы один участник"));
    }
    operations(threads, rounds)?;
    let barrier = Barrier::new(threads);
    let arrivals = AtomicU64::new(0);
    let leaders = AtomicU64::new(0);
    let violations = AtomicU64::new(0);

    parallel(threads, |_| {
        for phase in 1..=rounds {
            arrivals.fetch_add(1, Ordering::Relaxed);
            if barrier.arrive_and_wait() {
                leaders.fetch_add(1, Ordering::Relaxed);
            }
            if arrivals.load(Ordering::Relaxed) < phase * threads as u64 {
                violations.fetch_add(1, Ordering::Relaxed);
            }
        }
    })?;

    Ok(BarrierResult {
        leaders: leaders.load(Ordering::Relaxed),
        violations: violations.load(Ordering::Relaxed),
    })
}

pub struct LatchResult {
    pub completed: usize,
    pub premature: usize,
}

pub fn latch(threads: usize) -> io::Result<LatchResult> {
    let latch = Latch::new(threads);
    let arrivals = AtomicUsize::new(0);
    let completed = AtomicUsize::new(0);
    let premature = AtomicUsize::new(0);

    parallel(threads, |_| {
        arrivals.fetch_add(1, Ordering::Relaxed);
        latch.arrive_and_wait(1);
        if !latch.try_wait() || arrivals.load(Ordering::Relaxed) < threads {
            premature.fetch_add(1, Ordering::Relaxed);
        }
        completed.fetch_add(1, Ordering::Relaxed);
    })?;
    latch.wait();

    Ok(LatchResult {
        completed: completed.load(Ordering::Relaxed),
        premature: premature.load(Ordering::Relaxed),
    })
}

pub struct QueueResult {
    pub produced: u64,
    pub consumed: u64,
    pub sum: u128,
    pub expected_sum: u128,
    pub notifications: u64,
    pub elapsed: Duration,
}

pub fn queue(
    producers: usize,
    consumers: usize,
    items: u64,
    capacity: usize,
    storm: bool,
) -> io::Result<QueueResult> {
    let expected = operations(producers, items)?;
    if capacity == 0 || (consumers == 0 && expected > 0) || (storm && producers == 0) {
        return Err(invalid("проверьте ёмкость очереди и число участников"));
    }
    let participants = producers
        .checked_add(consumers)
        .ok_or_else(|| invalid("слишком много потоков"))?;
    let threads = participants
        .checked_add(usize::from(storm))
        .ok_or_else(|| invalid("слишком много потоков"))?;
    let queue = BoundedQueue::new(capacity);
    let remaining = AtomicUsize::new(producers);
    let produced = AtomicU64::new(0);
    let totals = Mutex::new((0_u64, 0_u128));
    let notifications = AtomicU64::new(0);
    if producers == 0 {
        queue.close();
    }

    let elapsed = parallel(threads, |index| {
        if index < producers {
            if storm {
                while notifications.load(Ordering::Relaxed) == 0 {
                    thread::yield_now();
                }
            }
            let offset = index as u64 * items;
            for position in 1..=items {
                queue
                    .push(offset + position)
                    .expect("очередь закрылась до завершения поставок");
            }
            produced.fetch_add(items, Ordering::Relaxed);
            if remaining.fetch_sub(1, Ordering::AcqRel) == 1 {
                queue.close();
            }
        } else if index < participants {
            let mut consumed = 0;
            let mut sum = 0;
            while let Some(value) = queue.pop() {
                consumed += 1;
                sum += u128::from(value);
            }
            let mut totals = totals.lock();
            totals.0 += consumed;
            totals.1 += sum;
        } else {
            while remaining.load(Ordering::Acquire) != 0 {
                queue.notify_spuriously();
                notifications.fetch_add(1, Ordering::Relaxed);
                thread::yield_now();
            }
        }
    })?;

    let (consumed, sum) = *totals.lock();
    let expected = u128::from(expected);
    Ok(QueueResult {
        produced: produced.load(Ordering::Relaxed),
        consumed,
        sum,
        expected_sum: expected * (expected + 1) / 2,
        notifications: notifications.load(Ordering::Relaxed),
        elapsed,
    })
}
