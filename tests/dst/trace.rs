//! A ring of the last events of the run in progress, printed when a seed
//! fails: what the store was asked, what it answered and which faults
//! struck, in order.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt::Write as _;

/// Events kept.
const KEEP: usize = 200;

thread_local! {
    static RING: RefCell<VecDeque<String>> = const { RefCell::new(VecDeque::new()) };
}

/// Records one event.
pub fn note(event: String) {
    RING.with(|r| {
        let mut r = r.borrow_mut();
        if r.len() == KEEP {
            r.pop_front();
        }
        r.push_back(event);
    });
}

/// Forgets every event (a new seed starts).
pub fn clear() {
    RING.with(|r| r.borrow_mut().clear());
}

/// The kept events, oldest first, one per line.
pub fn dump() -> String {
    RING.with(|r| {
        r.borrow().iter().fold(String::new(), |mut out, e| {
            let _ = writeln!(out, "    {e}");
            out
        })
    })
}
