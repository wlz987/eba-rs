use crate::prelude::*;
use crate::time::{Deadlines, Schedule};
use alloc::rc::Weak;
pub const READ: u32 = 1;
pub const TIMER: u32 = 2;
pub const WORK: u32 = 4;
pub const DELIVERY: u32 = 8;
#[derive(Clone, Copy, PartialEq, Eq)]
enum WakeKind {
    Scheduler,
    Callback,
}
#[derive(Clone)]
struct Wake {
    kind: WakeKind,
    callback: Rc<dyn Fn()>,
}
#[derive(Clone)]
pub struct Signal {
    flags: Cell<u32>,
    owner: RefCell<Option<(u64, String)>>,
    wake: RefCell<Option<Wake>>,
    unwake: RefCell<Option<Rc<dyn Fn()>>>,
    unbind: RefCell<Option<Rc<dyn Fn()>>>,
}
impl Signal {
    pub fn new() -> Self {
        Self {
            flags: Cell::new(0),
            owner: RefCell::new(None),
            wake: RefCell::new(None),
            unwake: RefCell::new(None),
            unbind: RefCell::new(None),
        }
    }
    pub fn flags(&self) -> u32 {
        self.flags.get()
    }
    pub fn has(&self, flag: u32) -> bool {
        self.flags.get() & flag != 0
    }
    pub fn notify(&self, flag: u32) {
        self.set_flags(flag);
        if self.is_bound() {
            let wake = self.wake_if(None);
            if let Some(wake) = wake {
                wake();
            }
        }
    }
    pub(crate) fn prepare_notify(&self, flag: u32) {
        self.set_flags(flag);
        if self.is_bound() {
            if let Some(wake) = self.wake_if(Some(WakeKind::Scheduler)) {
                wake();
            }
        }
    }
    pub(crate) fn run_external_wake(&self, flag: u32) {
        let kind = self.wake.borrow().as_ref().map(|wake| wake.kind);
        if matches!(kind, Some(WakeKind::Scheduler)) {
            return;
        }
        self.set_flags(flag);
        if self.is_bound() {
            if let Some(wake) = self.wake_if(Some(WakeKind::Callback)) {
                wake();
            }
        }
    }
    fn wake_if(&self, kind: Option<WakeKind>) -> Option<Rc<dyn Fn()>> {
        let slot = self.wake.borrow();
        let wake = slot.as_ref()?;
        if let Some(k) = kind {
            if wake.kind != k {
                return None;
            }
        }
        Some(wake.callback.clone())
    }
    pub fn clear(&self, flag: u32) {
        let previous = self.flags.get();
        let next = previous & !flag;
        self.flags.set(next);
        if previous != 0 && next == 0 && self.is_bound() {
            let unwake = self.unwake.borrow().clone();
            if let Some(unwake) = unwake {
                unwake();
            }
        }
    }
    pub(crate) fn set_flags(&self, flag: u32) {
        self.flags.set(self.flags.get() | flag);
    }
    pub fn set_wake(&self, wake: Rc<dyn Fn()>) {
        *self.wake.borrow_mut() = Some(Wake {
            kind: WakeKind::Callback,
            callback: wake,
        });
    }
    pub(crate) fn set_scheduler_wake(&self, wake: Rc<dyn Fn()>) {
        *self.wake.borrow_mut() = Some(Wake {
            kind: WakeKind::Scheduler,
            callback: wake,
        });
    }
    pub fn set_unwake(&self, unwake: Rc<dyn Fn()>) {
        *self.unwake.borrow_mut() = Some(unwake);
    }
    pub fn set_unbind(&self, unbind: Rc<dyn Fn()>) {
        *self.unbind.borrow_mut() = Some(unbind);
    }
    pub fn set(&self, flag: u32, on: bool) {
        if on {
            self.notify(flag);
        } else {
            self.clear(flag);
        }
    }
    pub fn bind(&self, owner_id: u64, actor: impl Into<String>) {
        let prior = self.owner.borrow().as_ref().map(|(id, _)| *id);
        if prior.is_some_and(|id| id != owner_id) {
            let unbind = self.unbind.borrow().clone();
            if let Some(unbind) = unbind {
                unbind();
            }
        }
        *self.owner.borrow_mut() = Some((owner_id, actor.into()));
        if self.flags.get() != 0 {
            let wake = self.wake_if(None);
            if let Some(wake) = wake {
                wake();
            }
        }
    }
    pub fn is_bound(&self) -> bool {
        self.owner.borrow().is_some()
    }
    pub fn bound_to(&self, owner_id: u64) -> bool {
        self.owner
            .borrow()
            .as_ref()
            .map(|(id, _)| *id == owner_id)
            .unwrap_or(false)
    }
    pub fn actor(&self) -> Option<String> {
        self.owner.borrow().as_ref().map(|(_, a)| a.clone())
    }
    pub fn detach(&self) {
        if self.is_bound() {
            let unbind = self.unbind.borrow().clone();
            if let Some(unbind) = unbind {
                unbind();
            }
        }
        *self.owner.borrow_mut() = None;
    }
}
impl Default for Signal {
    fn default() -> Self {
        Self::new()
    }
}
pub struct Interest {
    key: u64,
    topic: String,
    signal: Rc<Signal>,
    owners: RefCell<BTreeSet<u64>>,
    candidates: RefCell<BTreeSet<String>>,
}
impl Interest {
    pub fn new(key: u64, topic: impl Into<String>, signal: Rc<Signal>) -> Self {
        Self {
            key,
            topic: topic.into(),
            signal,
            owners: RefCell::new(BTreeSet::new()),
            candidates: RefCell::new(BTreeSet::new()),
        }
    }
    pub fn key(&self) -> u64 {
        self.key
    }
    pub fn topic(&self) -> &str {
        &self.topic
    }
    pub fn signal(&self) -> &Rc<Signal> {
        &self.signal
    }
    pub fn notify(&self) {
        self.candidates.borrow_mut().insert(self.topic.clone());
        self.signal.notify(DELIVERY);
    }
    pub fn owners_len(&self) -> usize {
        self.owners.borrow().len()
    }
    fn add_owner(&self, id: u64) {
        self.owners.borrow_mut().insert(id);
    }
    fn remove_owner(&self, id: u64) {
        self.owners.borrow_mut().remove(&id);
    }
}
pub struct Watchers {
    id: u64,
    waiting: RefCell<BTreeMap<u64, Weak<Interest>>>,
    on_empty: Option<Box<dyn Fn()>>,
}
impl Watchers {
    pub fn new(id: u64, on_empty: Option<Box<dyn Fn()>>) -> Self {
        Self {
            id,
            waiting: RefCell::new(BTreeMap::new()),
            on_empty,
        }
    }
    pub fn watch(&self, interest: &Rc<Interest>) {
        self.waiting
            .borrow_mut()
            .insert(interest.key(), Rc::downgrade(interest));
        interest.add_owner(self.id);
    }
    pub fn watched(&self) -> usize {
        self.waiting.borrow().len()
    }
    pub fn live(&self) -> Vec<Rc<Interest>> {
        let mut dead = Vec::new();
        let mut alive = Vec::new();
        for (k, w) in self.waiting.borrow().iter() {
            match w.upgrade() {
                Some(i) => alive.push(i),
                None => dead.push(*k),
            }
        }
        if !dead.is_empty() {
            let mut map = self.waiting.borrow_mut();
            for k in dead {
                map.remove(&k);
            }
        }
        alive
    }
    pub fn remove(&self, interest: &Interest) -> bool {
        let removed = self.waiting.borrow_mut().remove(&interest.key()).is_some();
        if removed {
            interest.remove_owner(self.id);
            if self.waiting.borrow().is_empty() {
                if let Some(hook) = &self.on_empty {
                    hook();
                }
            }
        }
        removed
    }
    pub fn notify(&self) {
        let snapshot: Vec<Rc<Interest>> = self
            .waiting
            .borrow()
            .values()
            .filter_map(|w| w.upgrade())
            .collect();
        if snapshot.is_empty() {
            return;
        }
        self.waiting.borrow_mut().clear();
        for i in &snapshot {
            i.remove_owner(self.id);
        }
        if let Some(hook) = &self.on_empty {
            hook();
        }
        for i in snapshot {
            i.notify();
        }
    }
}
pub struct Agenda {
    ids: BTreeMap<String, u64>,
    names: Vec<Option<String>>,
    ready: BTreeSet<u64>,
    ready_order: VecDeque<u64>,
    active: BTreeSet<u64>,
    deadlines: Deadlines<u64>,
    signals: BTreeMap<u64, Rc<Signal>>,
    next_id: u64,
    fault: RefCell<Option<String>>,
}
impl Agenda {
    pub fn take_fault(&self) -> Option<String> {
        self.fault.borrow_mut().take()
    }
    pub fn set_fault(&self, message: impl Into<String>) {
        *self.fault.borrow_mut() = Some(message.into());
    }
    pub fn new() -> Self {
        Self {
            ids: BTreeMap::new(),
            names: Vec::new(),
            ready: BTreeSet::new(),
            ready_order: VecDeque::new(),
            active: BTreeSet::new(),
            deadlines: Deadlines::new(),
            signals: BTreeMap::new(),
            next_id: 0,
            fault: RefCell::new(None),
        }
    }
    fn intern(&mut self, actor: &str) -> u64 {
        if let Some(id) = self.ids.get(actor) {
            return *id;
        }
        let id = self.next_id;
        self.next_id += 1;
        self.ids.insert(actor.to_string(), id);
        self.names.push(Some(actor.to_string()));
        id
    }
    fn lookup(&self, actor: &str) -> Option<u64> {
        self.ids.get(actor).copied()
    }
    pub fn id_of(&self, actor: &str) -> Option<u64> {
        self.lookup(actor)
    }
    pub fn bind_signal(&mut self, actor: &str, signal: Rc<Signal>) {
        let id = self.intern(actor);
        self.signals.insert(id, signal);
    }
    pub fn unbind_signal(&mut self, actor: &str) {
        if let Some(id) = self.lookup(actor) {
            self.unbind_signal_id(id);
        }
    }
    fn enqueue_ready(&mut self, id: u64) {
        if self.ready.insert(id) {
            self.ready_order.push_back(id);
        }
    }
    fn unqueue_ready(&mut self, id: u64) {
        if self.ready.remove(&id) {
            self.ready_order.retain(|queued| *queued != id);
        }
    }
    pub fn enqueue(&mut self, actor: &str) {
        let id = self.intern(actor);
        self.active.insert(id);
        self.enqueue_ready(id);
    }
    pub fn enqueue_id(&mut self, id: u64) {
        if self
            .names
            .get(id as usize)
            .and_then(Option::as_ref)
            .is_none()
        {
            return;
        }
        self.active.insert(id);
        self.enqueue_ready(id);
    }
    pub fn unqueue(&mut self, actor: &str) {
        if let Some(id) = self.lookup(actor) {
            self.unqueue_ready(id);
        }
    }
    pub fn unqueue_id(&mut self, id: u64) {
        self.unqueue_ready(id);
    }
    pub fn ready_size(&self) -> usize {
        self.ready.len()
    }
    pub fn pop(&mut self) -> Option<String> {
        let id = loop {
            let id = self.ready_order.pop_front()?;
            if self.ready.remove(&id) {
                break id;
            }
        };
        self.names.get(id as usize).and_then(|n| n.clone())
    }
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.deadlines.next_ms()
    }
    pub fn due(&mut self, now_ms: u64) {
        while let Some(id) = self.deadlines.peek_due(now_ms) {
            self.deadlines.remove(&id);
            if let Some(sig) = self.signals.get(&id) {
                sig.notify(TIMER);
            }
        }
    }
    pub fn update(&mut self, actor: &str, deadline: Option<u64>, active: bool, ready: bool) {
        let id = self.intern(actor);
        self.update_id(id, deadline, active, ready);
    }

    pub(crate) fn is_signalled(&self, id: u64) -> bool {
        self.signals
            .get(&id)
            .is_some_and(|signal| signal.flags() != 0)
    }

    pub(crate) fn next_active_after(&self, after: Option<u64>) -> Option<(u64, &str)> {
        let range = match after {
            Some(a) => (core::ops::Bound::Excluded(a), core::ops::Bound::Unbounded),
            None => (core::ops::Bound::Unbounded, core::ops::Bound::Unbounded),
        };

        self.active
            .range(range)
            .find_map(|&id| self.names.get(id as usize)?.as_deref().map(|n| (id, n)))
    }

    pub(crate) fn update_id(&mut self, id: u64, deadline: Option<u64>, active: bool, ready: bool) {
        if let Some(d) = deadline {
            let d = crate::time::safe_deadline(d).expect("agenda deadline must be safe");
            if self.deadlines.at(&id) != Some(d) {
                self.deadlines.remove(&id);
                let _ = self.deadlines.add(id, d);
            }
        } else {
            self.deadlines.remove(&id);
        }

        if active {
            self.active.insert(id);
        } else {
            self.active.remove(&id);
        }

        if ready {
            self.enqueue_ready(id);
        } else {
            self.unqueue_ready(id);
        }
    }

    pub(crate) fn unbind_signal_id(&mut self, id: u64) {
        self.signals.remove(&id);
        self.unqueue_ready(id);
        self.active.remove(&id);
        self.deadlines.remove(&id);
    }

    pub fn remove(&mut self, actor: &str) {
        if let Some(id) = self.lookup(actor) {
            if let Some(sig) = self.signals.get(&id) {
                sig.detach();
            }
            self.signals.remove(&id);
            self.unqueue_ready(id);
            self.active.remove(&id);
            self.deadlines.remove(&id);
            self.ids.remove(actor);
            if let Some(slot) = self.names.get_mut(id as usize) {
                *slot = None;
            }
        }
    }
    pub fn schedule(&self, now_ms: u64) -> Schedule {
        let deadline = self.deadlines.next_ms();
        Schedule::new(
            !self.ready.is_empty() || deadline.map(|d| d <= now_ms).unwrap_or(false),
            deadline,
            self.active.is_empty(),
            Some(now_ms),
        )
    }
}
impl Default for Agenda {
    fn default() -> Self {
        Self::new()
    }
}
