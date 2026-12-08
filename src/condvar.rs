use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread::{self, Thread};

use crate::mutex::MutexGuard;
use crate::spin::SpinLock;

struct Sleeper {
    thread: Thread,
    generation: AtomicU64,
}

impl Sleeper {
    fn notify(&self, generation: u64) {
        self.generation.store(generation, Ordering::Release);
        self.thread.unpark();
    }
}

struct Queue {
    generation: u64,
    sleepers: VecDeque<Arc<Sleeper>>,
}

pub struct Condvar {
    queue: SpinLock<Queue>,
}

impl Condvar {
    pub const fn new() -> Self {
        Self {
            queue: SpinLock::new(Queue {
                generation: 0,
                sleepers: VecDeque::new(),
            }),
        }
    }

    pub fn wait<'a, T>(&self, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
        let mutex = guard.mutex();
        let (sleeper, generation) = {
            let mut queue = self.queue.lock();
            let generation = queue.generation;
            let sleeper = Arc::new(Sleeper {
                thread: thread::current(),
                generation: AtomicU64::new(generation),
            });
            queue.sleepers.push_back(Arc::clone(&sleeper));
            (sleeper, generation)
        };
        drop(guard);

        // Только выбранные для оповещения потоки получают новое поколение.
        // Если оповещение уже пришло, park не нужен.
        while sleeper.generation.load(Ordering::Acquire) == generation {
            thread::park();
        }
        mutex.lock()
    }

    pub fn wait_until<'a, T>(
        &self,
        mut guard: MutexGuard<'a, T>,
        mut predicate: impl FnMut(&mut T) -> bool,
    ) -> MutexGuard<'a, T> {
        while !predicate(&mut guard) {
            guard = self.wait(guard);
        }
        guard
    }

    pub fn notify_one(&self) {
        let (sleeper, generation) = {
            let mut queue = self.queue.lock();
            queue.generation = queue.generation.wrapping_add(1);
            (queue.sleepers.pop_front(), queue.generation)
        };
        if let Some(sleeper) = sleeper {
            sleeper.notify(generation);
        }
    }

    pub fn notify_all(&self) {
        let (sleepers, generation) = {
            let mut queue = self.queue.lock();
            queue.generation = queue.generation.wrapping_add(1);
            (std::mem::take(&mut queue.sleepers), queue.generation)
        };
        for sleeper in sleepers {
            sleeper.notify(generation);
        }
    }
}

impl Default for Condvar {
    fn default() -> Self {
        Self::new()
    }
}
