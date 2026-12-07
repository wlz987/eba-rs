use crate::errors::{EbaError, Result};
use crate::prelude::*;
use core::cmp::Ordering;
pub const MAX_TIMER_DELAY_MS: u64 = 2_147_483_647;
pub struct WakeTicket {
    fired: Cell<bool>,
    waiter: RefCell<Option<Rc<dyn Fn()>>>,
}
impl WakeTicket {
    pub fn new() -> Self {
        Self {
            fired: Cell::new(false),
            waiter: RefCell::new(None),
        }
    }
    pub fn fire(&self) {
        self.fired.set(true);
        let waiter = self.waiter.borrow().clone();
        if let Some(w) = waiter {
            w();
        }
    }
    pub fn consume(&self) -> bool {
        let fired = self.fired.get();
        self.fired.set(false);
        fired
    }
    pub fn arm(&self, waiter: Rc<dyn Fn()>) {
        *self.waiter.borrow_mut() = Some(waiter.clone());
        if self.fired.get() {
            waiter();
        }
    }
    pub fn disarm(&self, waiter: &Rc<dyn Fn()>) {
        let mut slot = self.waiter.borrow_mut();
        if slot.as_ref().is_some_and(|cur| Rc::ptr_eq(cur, waiter)) {
            *slot = None;
        }
    }
}
impl Default for WakeTicket {
    fn default() -> Self {
        Self::new()
    }
}
pub trait Clock {
    fn now_ms(&self) -> u64;
    fn arms_timer(&self) -> bool {
        true
    }
}
pub struct PinnedClock(u64);
impl Clock for PinnedClock {
    fn now_ms(&self) -> u64 {
        self.0
    }
    fn arms_timer(&self) -> bool {
        false
    }
}
pub fn pin_clock(now_ms: u64) -> PinnedClock {
    PinnedClock(now_ms)
}
pub struct ManualClock {
    now: Cell<u64>,
}
impl ManualClock {
    pub fn new(now_ms: u64) -> Self {
        Self {
            now: Cell::new(now_ms),
        }
    }
    pub fn advance(&self, ms: u64) {
        self.now.set(self.now.get().saturating_add(ms));
    }
}
impl Clock for ManualClock {
    fn now_ms(&self) -> u64 {
        self.now.get()
    }
    fn arms_timer(&self) -> bool {
        false
    }
}
#[cfg(feature = "std")]
pub struct MonotonicClock {
    start: std::time::Instant,
}
#[cfg(feature = "std")]
impl MonotonicClock {
    pub fn new() -> Self {
        Self {
            start: std::time::Instant::now(),
        }
    }
}
#[cfg(feature = "std")]
impl Default for MonotonicClock {
    fn default() -> Self {
        Self::new()
    }
}
#[cfg(feature = "std")]
impl Clock for MonotonicClock {
    fn now_ms(&self) -> u64 {
        self.start.elapsed().as_millis() as u64
    }
}
pub fn safe_deadline(value: u64) -> Result<u64> {
    const MAX_SAFE_INTEGER: u64 = (1u64 << 53) - 1;
    if value > MAX_SAFE_INTEGER {
        return Err(EbaError::Clock("deadline_ms must be a safe integer".into()));
    }
    Ok(value)
}
pub fn saturating_now(clock: &dyn Clock) -> u64 {
    clock.now_ms()
}
struct Key<T>(u64, u64, T);
impl<T> PartialEq for Key<T> {
    fn eq(&self, other: &Self) -> bool {
        (self.0, self.1) == (other.0, other.1)
    }
}
impl<T> Eq for Key<T> {}
impl<T> PartialOrd for Key<T> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<T> Ord for Key<T> {
    fn cmp(&self, other: &Self) -> Ordering {
        (other.0, other.1).cmp(&(self.0, self.1))
    }
}
pub struct Deadlines<T> {
    items: BinaryHeap<Key<T>>,
    seq: u64,
}
impl<T: Clone + PartialEq> Default for Deadlines<T> {
    fn default() -> Self {
        Self::new()
    }
}
impl<T: Clone + PartialEq> Deadlines<T> {
    pub fn new() -> Self {
        Self {
            items: BinaryHeap::new(),
            seq: 0,
        }
    }
    pub fn at(&self, id: &T) -> Option<u64> {
        self.items.iter().find(|k| k.2 == *id).map(|k| k.0)
    }
    pub fn next_ms(&self) -> Option<u64> {
        self.items.peek().map(|k| k.0)
    }
    pub fn add(&mut self, id: T, at: u64) -> Result<()> {
        if self.at(&id).is_some() {
            return Err(EbaError::Other("duplicate deadline".into()));
        }
        self.seq += 1;
        self.items.push(Key(at, self.seq, id));
        Ok(())
    }
    pub fn remove(&mut self, id: &T) {
        self.items.retain(|k| k.2 != *id);
    }
    pub(crate) fn due_in_order(&self, now_ms: u64) -> Vec<T> {
        let mut due: Vec<&Key<T>> = self.items.iter().filter(|k| k.0 <= now_ms).collect();
        due.sort_by_key(|k| (k.0, k.1));
        due.into_iter().map(|k| k.2.clone()).collect()
    }
    pub fn peek_due(&self, now_ms: u64) -> Option<T> {
        match self.items.peek() {
            Some(k) if k.0 <= now_ms => Some(k.2.clone()),
            _ => None,
        }
    }
    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}
#[derive(Clone, Debug)]
pub struct Schedule {
    pub ready: bool,
    pub next_deadline_ms: Option<u64>,
    pub is_quiescent: bool,
    pub now_ms: Option<u64>,
}
impl Schedule {
    pub fn new(
        ready: bool,
        next_deadline_ms: Option<u64>,
        is_quiescent: bool,
        now_ms: Option<u64>,
    ) -> Self {
        Self {
            ready,
            next_deadline_ms,
            is_quiescent,
            now_ms,
        }
    }
}
pub struct Wake {
    fired: Cell<bool>,
}
impl Wake {
    pub fn new() -> Self {
        Self {
            fired: Cell::new(false),
        }
    }
    pub fn fire(&self) {
        self.fired.set(true);
    }
    pub fn consume(&self) -> bool {
        let v = self.fired.get();
        self.fired.set(false);
        v
    }
}
impl Default for Wake {
    fn default() -> Self {
        Self::new()
    }
}
