use super::{Inbox, InboxState};
use crate::envelope::Envelope;
use crate::notify::READ;
use crate::prelude::*;

pub(super) enum ReadSlot {
    Idle,
    Reserved,
    Withdrawn,
}

pub struct Receiver {
    state: Rc<RefCell<InboxState>>,
    managed: bool,
    active: Cell<bool>,
    borrows: Cell<usize>,
}

impl Receiver {
    pub(super) fn new(state: Rc<RefCell<InboxState>>, managed: bool) -> Self {
        Self {
            state,
            managed,
            active: Cell::new(true),
            borrows: Cell::new(0),
        }
    }

    fn can_read(&self, state: &InboxState) -> bool {
        self.active.get() && self.managed == state.managed && !state.closed
    }

    pub fn is_active(&self) -> bool {
        self.can_read(&self.state.borrow())
    }

    pub fn borrow(&self) -> bool {
        if !self.is_active() {
            return false;
        }
        self.borrows.set(self.borrows.get() + 1);
        true
    }

    pub fn unborrow(&self) {
        self.borrows.set(self.borrows.get().saturating_sub(1));
    }

    pub fn borrowed(&self) -> usize {
        self.borrows.get()
    }

    pub fn try_recv(&self) -> Option<Envelope> {
        let mut state = self.state.borrow_mut();
        if !self.can_read(&state) || !matches!(state.reading, ReadSlot::Idle) {
            return None;
        }
        if state.fifo.len() > 1 {
            return state.fifo.pop();
        }
        let Some(signal) = state.signal.clone() else {
            return state.fifo.pop();
        };
        if self.managed || state.fifo.len() == 0 {
            let letter = state.fifo.pop();
            drop(state);
            signal.clear(READ);
            return letter;
        }
        state.reading = ReadSlot::Reserved;
        let reservation = ReadReservation(&self.state);
        drop(state);
        signal.clear(READ);
        reservation.commit()
    }

    pub fn close(&self) -> bool {
        let mut state = self.state.borrow_mut();
        if self.managed != state.managed {
            return false;
        }
        let started = self.active.replace(false);
        if !started && !state.closed {
            return false;
        }
        let transitioned = !state.closed;
        if transitioned {
            state.closed = true;
            state.seized = state.take_letters();
        }
        let signal = state.signal.clone();
        drop(state);
        if let Some(signal) = signal {
            signal.clear(READ);
            if transitioned {
                Inbox::notify_closed(&Some(signal));
            }
        }
        started
    }

    pub fn take(&self) -> Receiver {
        assert!(self.is_active(), "receiver transferred or closed");
        assert_eq!(self.borrows.get(), 0, "receiver is borrowed");
        assert!(
            matches!(self.state.borrow().reading, ReadSlot::Idle),
            "inbox read is in flight"
        );
        self.active.set(false);
        Self::new(self.state.clone(), self.managed)
    }
}

struct ReadReservation<'a>(&'a RefCell<InboxState>);

impl ReadReservation<'_> {
    fn commit(self) -> Option<Envelope> {
        let mut state = self.0.borrow_mut();
        if state.closed {
            return None;
        }
        match core::mem::replace(&mut state.reading, ReadSlot::Idle) {
            ReadSlot::Reserved => state.fifo.pop(),
            _ => None,
        }
    }
}

impl Drop for ReadReservation<'_> {
    fn drop(&mut self) {
        let mut state = self.0.borrow_mut();
        if matches!(
            core::mem::replace(&mut state.reading, ReadSlot::Idle),
            ReadSlot::Reserved
        ) && !state.closed
        {
            if let Some(signal) = &state.signal {
                signal.set_flags(READ);
            }
        }
    }
}
