use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{condvar::Condvar, mutex::Mutex};

pub struct Semaphore {
    permits: AtomicUsize,
    gate: Mutex<()>,
    available: Condvar,
}

impl Semaphore {
    pub const fn new(permits: usize) -> Self {
        Self {
            permits: AtomicUsize::new(permits),
            gate: Mutex::new(()),
            available: Condvar::new(),
        }
    }

    pub fn try_acquire(&self) -> bool {
        let mut current = self.permits.load(Ordering::Relaxed);
        while current != 0 {
            match self.permits.compare_exchange_weak(
                current,
                current - 1,
                Ordering::Acquire,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(actual) => current = actual,
            }
        }
        false
    }

    pub fn acquire(&self) {
        if !self.try_acquire() {
            drop(
                self.available
                    .wait_until(self.gate.lock(), |_| self.try_acquire()),
            );
        }
    }

    pub fn release(&self, count: usize) {
        if count == 0 {
            return;
        }
        {
            // Gate связывает публикацию разрешений с постановкой в очередь.
            let _guard = self.gate.lock();
            let mut current = self.permits.load(Ordering::Relaxed);
            loop {
                let next = current.checked_add(count).expect("переполнение семафора");
                match self.permits.compare_exchange_weak(
                    current,
                    next,
                    Ordering::Release,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(actual) => current = actual,
                }
            }
        }

        if count == 1 {
            self.available.notify_one();
        } else {
            self.available.notify_all();
        }
    }
}
