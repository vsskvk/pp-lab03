use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{condvar::Condvar, mutex::Mutex};

pub struct Latch {
    remaining: AtomicUsize,
    gate: Mutex<()>,
    opened: Condvar,
}

impl Latch {
    pub const fn new(count: usize) -> Self {
        Self {
            remaining: AtomicUsize::new(count),
            gate: Mutex::new(()),
            opened: Condvar::new(),
        }
    }

    pub fn count_down(&self, count: usize) {
        let opened = {
            let _guard = self.gate.lock();
            let remaining = self.remaining.load(Ordering::Relaxed);
            let next = remaining.saturating_sub(count);
            self.remaining.store(next, Ordering::Release);
            remaining != 0 && next == 0
        };
        if opened {
            self.opened.notify_all();
        }
    }

    pub fn try_wait(&self) -> bool {
        self.remaining.load(Ordering::Acquire) == 0
    }

    pub fn wait(&self) {
        if !self.try_wait() {
            drop(
                self.opened
                    .wait_until(self.gate.lock(), |_| self.try_wait()),
            );
        }
    }

    pub fn arrive_and_wait(&self, count: usize) {
        self.count_down(count);
        self.wait();
    }
}
