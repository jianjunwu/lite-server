//! Test-only synchronization point for the drain/submit race.
//!
//! Arming the gate makes the next `try_submit` on THIS thread pause right
//! after it has taken the queue entry and counted the request, so a test can
//! interleave `begin_drain` deterministically instead of relying on thread
//! scheduling.

use std::cell::RefCell;
use std::sync::{Arc, Condvar, Mutex};

struct State {
    reached: bool,
    released: bool,
}

pub(crate) struct Gate {
    state: Mutex<State>,
    cv: Condvar,
}

impl Gate {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                reached: false,
                released: false,
            }),
            cv: Condvar::new(),
        })
    }

    /// Arm this gate for the calling thread.
    pub(crate) fn arm(self: &Arc<Self>) {
        GATE.with(|slot| *slot.borrow_mut() = Some(self.clone()));
    }

    /// Block until `try_submit` reaches the gate.
    pub(crate) fn wait_reached(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        while !state.reached {
            state = self.cv.wait(state).unwrap_or_else(|e| e.into_inner());
        }
    }

    /// Let the paused `try_submit` continue.
    pub(crate) fn release(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.released = true;
        self.cv.notify_all();
    }
}

thread_local! {
    static GATE: RefCell<Option<Arc<Gate>>> = const { RefCell::new(None) };
}

/// Called by `try_submit` on the test-only path. No-op unless a test armed
/// the gate for this thread.
pub(crate) fn pause_after_entry() {
    let gate = GATE.with(|slot| slot.borrow_mut().take());
    let Some(gate) = gate else {
        return;
    };
    let mut state = gate.state.lock().unwrap_or_else(|e| e.into_inner());
    state.reached = true;
    gate.cv.notify_all();
    while !state.released {
        state = gate.cv.wait(state).unwrap_or_else(|e| e.into_inner());
    }
}
