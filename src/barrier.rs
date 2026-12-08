use crate::{condvar::Condvar, mutex::Mutex};

struct State {
    generation: u64,
    arrived: usize,
}

pub struct Barrier {
    participants: usize,
    state: Mutex<State>,
    next_generation: Condvar,
}

impl Barrier {
    pub const fn new(participants: usize) -> Self {
        assert!(participants > 0, "барьеру нужен хотя бы один участник");
        Self {
            participants,
            state: Mutex::new(State {
                generation: 0,
                arrived: 0,
            }),
            next_generation: Condvar::new(),
        }
    }

    pub fn arrive_and_wait(&self) -> bool {
        let mut state = self.state.lock();
        let generation = state.generation;
        state.arrived += 1;
        if state.arrived == self.participants {
            state.arrived = 0;
            state.generation = generation.wrapping_add(1);
            drop(state);
            self.next_generation.notify_all();
            true
        } else {
            drop(
                self.next_generation
                    .wait_until(state, |state| state.generation != generation),
            );
            false
        }
    }
}
