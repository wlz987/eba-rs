mod bus;
mod receiver;
use crate::envelope::{Address, DeliveryTag, Envelope, EnvelopeId};
use crate::pattern::Pattern;
use crate::prelude::*;
pub use bus::{Bus, ClaimToken, TrustPolicy};
use receiver::ReadSlot;
pub use receiver::Receiver;
struct Fifo<T> {
    items: VecDeque<T>,
    capacity: usize,
}
impl<T> Fifo<T> {
    fn new(capacity: usize) -> Self {
        Self {
            items: VecDeque::new(),
            capacity,
        }
    }
    fn can_enqueue(&self) -> bool {
        self.items.len() < self.capacity
    }
    fn push(&mut self, item: T) -> bool {
        if !self.can_enqueue() {
            return false;
        }
        self.items.push_back(item);
        true
    }
    fn push_latest(&mut self, item: T, same_key: impl Fn(&T) -> bool) -> bool {
        self.items.retain(|x| !same_key(x));
        self.push(item)
    }
    fn pop(&mut self) -> Option<T> {
        self.items.pop_front()
    }
    fn len(&self) -> usize {
        self.items.len()
    }
}
struct InboxState {
    fifo: Fifo<Envelope>,
    closed: bool,
    managed: bool,
    reading: ReadSlot,
    work_paused: bool,
    seized: Vec<Envelope>,
    route_refs: usize,
    signal: Option<Rc<crate::notify::Signal>>,
}

impl InboxState {
    fn invalidate_read(&mut self, matches: &impl Fn(&Envelope) -> bool) {
        if matches!(self.reading, ReadSlot::Reserved)
            && self.fifo.items.front().is_some_and(matches)
        {
            self.reading = ReadSlot::Withdrawn;
        }
    }

    fn take_letters(&mut self) -> Vec<Envelope> {
        self.reading = ReadSlot::Idle;
        let mut letters = core::mem::take(&mut self.seized);
        letters.extend(self.fifo.items.drain(..));
        letters
    }
}
#[derive(Clone)]
pub struct Inbox {
    state: Rc<RefCell<InboxState>>,
}
#[derive(Clone)]
pub(crate) struct RequestDelivery {
    pub(crate) inbox: Inbox,
    pub(crate) id: EnvelopeId,
    pub(crate) tag: DeliveryTag,
}

impl Inbox {
    pub(crate) fn same_inbox(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.state, &other.state)
    }
    pub(crate) fn identity(&self) -> usize {
        Rc::as_ptr(&self.state) as usize
    }

    pub fn new(capacity: usize) -> Self {
        Self {
            state: Rc::new(RefCell::new(InboxState {
                fifo: Fifo::new(capacity),
                closed: false,
                managed: false,
                reading: ReadSlot::Idle,
                work_paused: false,
                seized: Vec::new(),
                route_refs: 0,
                signal: None,
            })),
        }
    }
    pub fn capacity(&self) -> usize {
        self.state.borrow().fifo.capacity
    }
    pub fn remaining(&self) -> usize {
        let s = self.state.borrow();
        if s.closed {
            return 0;
        }
        s.fifo.capacity - s.fifo.len()
    }
    pub(crate) fn has_readable(&self) -> bool {
        let s = self.state.borrow();
        !s.closed && s.fifo.len() != 0
    }
    pub fn is_closed(&self) -> bool {
        self.state.borrow().closed
    }
    pub(crate) fn can_adopt(&self) -> bool {
        let state = self.state.borrow();
        !state.closed
            && !state.managed
            && matches!(state.reading, ReadSlot::Idle)
            && !state
                .signal
                .as_ref()
                .is_some_and(|signal| signal.is_bound())
    }
    pub(crate) fn bind_runtime_signal(&self, signal: Rc<crate::notify::Signal>) -> Receiver {
        let mut state = self.state.borrow_mut();
        state.managed = true;
        state.signal = Some(signal);
        Receiver::new(self.state.clone(), true)
    }
    pub fn close(&mut self) {
        let signal = {
            let mut state = self.state.borrow_mut();
            if state.closed {
                return;
            }
            state.closed = true;
            state.signal.clone()
        };
        Self::notify_closed(&signal);
    }
    fn notify_closed(signal: &Option<Rc<crate::notify::Signal>>) {
        if let Some(sig) = signal {
            sig.notify(crate::notify::WORK);
        }
    }
    pub(crate) fn retire(&self) -> Vec<Envelope> {
        let mut state = self.state.borrow_mut();
        state.closed = true;
        state.signal = None;

        state.take_letters()
    }
    pub fn receiver(&self) -> Receiver {
        Receiver::new(self.state.clone(), false)
    }
    pub fn can_enqueue(&self, kind: &str) -> bool {
        let s = self.state.borrow();
        if s.closed || !s.fifo.can_enqueue() {
            return false;
        }
        !(s.work_paused && matches!(kind, "event" | "request"))
    }
    pub fn pause_work(&self) {
        self.state.borrow_mut().work_paused = true;
    }
    pub fn resume_work(&self) {
        let (was_paused, signal) = {
            let mut s = self.state.borrow_mut();
            let was = s.work_paused;
            s.work_paused = false;
            (was, s.signal.clone())
        };
        if was_paused {
            if let Some(sig) = signal {
                sig.notify(crate::notify::READ | crate::notify::WORK);
            }
        }
    }
    pub fn route_refs(&self) -> usize {
        self.state.borrow().route_refs
    }
    pub fn bind_signal(&self, signal: Rc<crate::notify::Signal>) {
        let mut state = self.state.borrow_mut();
        if !state.managed {
            state.signal = Some(signal);
        }
    }
    pub(crate) fn enqueue_quiet(&self, envelope: Envelope) -> bool {
        self.state.borrow_mut().fifo.push(envelope)
    }
    pub(crate) fn mark_read_prepare(&self) {
        let signal = self.state.borrow().signal.clone();
        if let Some(sig) = signal {
            sig.prepare_notify(crate::notify::READ | crate::notify::WORK);
        }
    }
    pub(crate) fn mark_read_external(&self) {
        let signal = self.state.borrow().signal.clone();
        if let Some(sig) = signal {
            sig.run_external_wake(crate::notify::READ | crate::notify::WORK);
        }
    }
    pub(crate) fn mark_read(&self) {
        let signal = self.state.borrow().signal.clone();
        if let Some(sig) = signal {
            sig.notify(crate::notify::READ | crate::notify::WORK);
        }
    }
    pub fn bound_to(&self, home: u64) -> bool {
        self.state
            .borrow()
            .signal
            .as_ref()
            .is_some_and(|s| s.bound_to(home))
    }
    pub fn remove_by_id(&self, id: &EnvelopeId) -> bool {
        if self.state.borrow().managed {
            return false;
        }
        self.remove_matching(|envelope| &envelope.header.id == id)
    }

    pub(crate) fn remove_delivery(&self, tag: &DeliveryTag) -> bool {
        self.remove_matching(|envelope| envelope.matches_delivery(tag))
    }

    fn remove_matching(&self, matches: impl Fn(&Envelope) -> bool) -> bool {
        let mut state = self.state.borrow_mut();
        state.invalidate_read(&matches);
        let before = state.fifo.len();
        state.fifo.items.retain(|envelope| !matches(envelope));
        before != state.fifo.len()
    }
    pub(crate) fn enqueue_latest_quiet(&self, envelope: Envelope) -> bool {
        let topic = envelope.header.topic.clone();
        let replaces = |e: &Envelope| Self::same_event(e, &topic);
        let mut state = self.state.borrow_mut();
        state.invalidate_read(&replaces);
        state.fifo.push_latest(envelope, replaces)
    }
    fn same_event(envelope: &Envelope, topic: &str) -> bool {
        matches!(envelope.header.address, Address::Event) && envelope.header.topic == topic
    }
    pub(crate) fn admits_latest(&self, envelope: &Envelope) -> bool {
        let state = self.state.borrow();
        if state.closed || state.work_paused {
            return false;
        }
        let topic = envelope.header.topic.as_str();
        state.fifo.can_enqueue()
            || state
                .fifo
                .items
                .iter()
                .any(|queued| Self::same_event(queued, topic))
    }
}
#[derive(Clone)]
struct Subscription {
    actor: String,
    pattern: Pattern,
    inbox: Inbox,
    count: usize,
}
pub struct Routes {
    subs: Vec<Subscription>,
}
impl Routes {
    fn new() -> Self {
        Self { subs: Vec::new() }
    }
    fn subscribe(&mut self, actor: &str, pattern: Pattern, inbox: Inbox) {
        let duplicate = self.subs.iter_mut().find(|s| {
            s.actor == actor
                && s.pattern.literal == pattern.literal
                && s.pattern.wildcard == pattern.wildcard
                && Rc::ptr_eq(&s.inbox.state, &inbox.state)
        });
        if let Some(existing) = duplicate {
            existing.inbox.state.borrow_mut().route_refs += 1;
            existing.count += 1;
            return;
        }
        inbox.state.borrow_mut().route_refs += 1;
        self.subs.push(Subscription {
            actor: actor.to_string(),
            pattern,
            inbox,
            count: 1,
        });
    }
    fn unsubscribe(&mut self, matches: impl Fn(&Subscription) -> bool) {
        self.subs.retain(|s| {
            if matches(s) {
                let refs = s.inbox.state.borrow().route_refs.saturating_sub(s.count);
                s.inbox.state.borrow_mut().route_refs = refs;
                false
            } else {
                true
            }
        });
    }
    fn matches<'a>(&'a self, topic: &'a str) -> impl Iterator<Item = &'a Subscription> + 'a {
        self.subs
            .iter()
            .filter(move |s| s.pattern.matches(topic) && !s.inbox.is_closed())
    }
    fn distinct_matches(&self, topic: &str) -> Vec<&Subscription> {
        let mut out: Vec<&Subscription> = Vec::new();
        for sub in &self.subs {
            if !sub.pattern.matches(topic) || sub.inbox.is_closed() {
                continue;
            }
            if !out
                .iter()
                .any(|seen| Rc::ptr_eq(&seen.inbox.state, &sub.inbox.state))
            {
                out.push(sub);
            }
        }
        out
    }
    fn subscription_count(&self, topic: &str, inbox: &Inbox) -> usize {
        self.matches(topic)
            .filter(|s| Rc::ptr_eq(&s.inbox.state, &inbox.state))
            .map(|s| s.count)
            .sum()
    }
}
