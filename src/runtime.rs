mod advance;
mod dirty;
mod drive;
mod front;
mod lifecycle;
pub(crate) mod local;
use crate::envelope::{make_envelope, Address, Completion, Envelope, IdGen, MakeEnvelope};
use crate::errors::{EbaError, Result};
use crate::job::core::{Core, HostState};
use crate::job::job::{CompletionSlot, JobHost};
use crate::job::{DEFAULT_ACTIVE_LIMIT, DEFAULT_RECORD_CAPACITY};
use crate::mail::Bus;
use crate::notify::{Agenda, Signal};
use crate::pattern::parse_pattern;
use crate::prelude::*;
use crate::record::{RecordLog, RecordSink};
use crate::time::{saturating_now, Clock, Schedule};
use crate::trace::{TraceSink, TraceTake};
use crate::value::Value;
pub use drive::Drive;
use front::Front;
use local::LocalBook;

#[derive(Clone, Debug)]
pub struct HostStats {
    pub active: usize,
    pub held: usize,
    pub queued: usize,
    pub pending: usize,
    pub rejected: usize,
    pub pending_cancels: usize,
    pub mailbox: usize,
    pub local_queued: usize,
    pub local_running: usize,
}
#[derive(Clone, Debug)]
pub struct RuntimeStats {
    pub hosts: usize,
    pub active: usize,
    pub held: usize,
    pub queued: usize,
    pub pending: usize,
    pub rejected: usize,
    pub pending_cancels: usize,
    pub mailbox: usize,
    pub local_queued: usize,
    pub local_running: usize,
    pub hosts_detail: BTreeMap<String, HostStats>,
}
#[derive(Debug)]
pub struct DurabilityGap {
    pub actor: String,
    pub recorded: u64,
    pub durable: u64,
    pub terminal_error: Option<EbaError>,
}

#[derive(Debug, Default)]
pub struct CloseReport {
    pub abandoned: Vec<Envelope>,
    pub durability_gaps: Vec<DurabilityGap>,
    pub error: Option<EbaError>,
}

impl CloseReport {
    fn is_empty(&self) -> bool {
        self.abandoned.is_empty() && self.durability_gaps.is_empty() && self.error.is_none()
    }

    fn take_from(&mut self, other: &mut Self) -> bool {
        if self.error.is_some() && other.error.is_some() {
            return false;
        }
        self.abandoned.append(&mut other.abandoned);
        self.durability_gaps.append(&mut other.durability_gaps);
        self.error = self.error.take().or(other.error.take());
        true
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Consume {
    Take,
    Check,
    Roots,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scope {
    Global,
    Generation(u64),
}

impl Scope {
    fn holds(self, host_id: u64) -> bool {
        match self {
            Scope::Global => true,
            Scope::Generation(id) => id == host_id,
        }
    }

    fn is_global(self) -> bool {
        matches!(self, Scope::Global)
    }
}

pub(super) enum CloseOutcome {
    Selected(Scope, CloseReport),
    Unknown(CloseReport),
}

pub(super) struct PendingClose {
    host_id: u64,
    actor: String,
    report: CloseReport,
}

pub struct Pending {
    slot: CompletionSlot,
}
impl Pending {
    pub fn ready(&self) -> Option<Completion> {
        self.slot.take()
    }

    pub fn peek(&self) -> Option<Completion> {
        self.slot.peek()
    }

    pub fn is_ready(&self) -> bool {
        self.slot.is_ready()
    }
}
pub struct Runtime {
    bus: Bus,
    clock: Rc<dyn Clock>,
    id_gen: Rc<dyn IdGen>,
    hosts: BTreeMap<String, Core>,
    agenda: Agenda,
    state: HostState,
    claim: Option<crate::mail::ClaimToken>,
    last_now_ms: Option<u64>,
    abandoned: Vec<Envelope>,
    pending_close: VecDeque<PendingClose>,
    max_host_generations: Option<usize>,
    dirty: Rc<RefCell<dirty::Dirty>>,
    front: Front,
    local: Rc<RefCell<LocalBook>>,
    trace: Option<TraceSink>,
}
impl Runtime {
    pub fn new(bus: Bus, clock: Rc<dyn Clock>, id_gen: Rc<dyn IdGen>) -> Result<Self> {
        Self::open(bus, clock, id_gen, None)
    }

    pub fn with_generation_limit(
        bus: Bus,
        clock: Rc<dyn Clock>,
        id_gen: Rc<dyn IdGen>,
        max_host_generations: usize,
    ) -> Result<Self> {
        Self::open(bus, clock, id_gen, Some(max_host_generations))
    }

    fn open(
        bus: Bus,
        clock: Rc<dyn Clock>,
        id_gen: Rc<dyn IdGen>,
        max_host_generations: Option<usize>,
    ) -> Result<Self> {
        let owner = 1u64;
        let claim = bus.claim(owner)?;
        let local = Rc::new(RefCell::new(LocalBook::new(
            bus.clone(),
            id_gen.clone(),
            DEFAULT_ACTIVE_LIMIT,
        )));
        let front = Front::new();
        Ok(Self {
            bus,
            clock,
            id_gen,
            hosts: BTreeMap::new(),
            agenda: Agenda::new(),
            state: HostState::Running,
            claim: Some(claim),
            last_now_ms: None,
            abandoned: Vec::new(),
            pending_close: VecDeque::new(),
            max_host_generations,
            dirty: Rc::new(RefCell::new(dirty::Dirty::new())),
            front,
            local,
            trace: None,
        })
    }

    pub fn set_trace_capacity(&mut self, capacity: usize) {
        let sink = (capacity > 0).then(|| TraceSink::new(capacity));
        self.local.borrow_mut().attach_trace(sink.clone());
        for core in self.hosts.values_mut() {
            core.attach_trace(sink.clone());
        }
        self.trace = sink;
    }

    pub fn take_trace(&mut self) -> TraceTake {
        self.trace.as_ref().map(TraceSink::take).unwrap_or_default()
    }
    pub fn add(&mut self, host: JobHost) -> Result<()> {
        self.add_with_options(host, crate::job::HostOptions::default())
    }
    pub fn add_with_options(
        &mut self,
        host: JobHost,
        options: crate::job::HostOptions,
    ) -> Result<()> {
        self.add_with_record_sink(host, options, Box::new(crate::record::MemorySink::new()))
    }
    pub fn add_with_record_sink(
        &mut self,
        host: JobHost,
        options: crate::job::HostOptions,
        sink: Box<dyn RecordSink>,
    ) -> Result<()> {
        if self.state != HostState::Running {
            return Err(EbaError::Closed("closed or reentrant runtime".into()));
        }
        let actor = host.actor_id.clone();
        if self.hosts.contains_key(&actor) {
            return Err(EbaError::Other("duplicate host actor".into()));
        }
        if !host.inbox.can_adopt() {
            return Err(EbaError::Other(
                "host inbox unavailable or already owned".into(),
            ));
        }
        if let Some(limit) = self.max_host_generations {
            if self.generations_in_use() >= limit {
                return Err(EbaError::Backpressure("host_generation_full".into()));
            }
        }
        let (id, reply_topic) = self.bus.next_reply_address()?;
        let reply_pattern = parse_pattern(&reply_topic)?;
        let signal = Rc::new(Signal::new());
        signal.bind(id, &actor);
        let records = RecordLog::new(sink, DEFAULT_RECORD_CAPACITY, 1);
        let mut core = Core::new(
            actor.clone(),
            host.inbox.clone(),
            host.make_job,
            signal.clone(),
            records,
            self.id_gen.clone(),
            id,
        );
        core.work_budget = options.work_budget;
        core.queue_limit = options.queue_limit;
        core.active_limit = options.active_limit;
        core.mailbox = crate::job::mailbox::Mailbox::new(options.mailbox_limit);
        core.timeout = options.request_timeout_ms;
        core.attach_local(self.local.clone());
        core.attach_trace(self.trace.clone());
        self.local
            .borrow_mut()
            .register_host(&actor, host.inbox.clone());
        core.reply_to = reply_topic;
        core.bind_runtime_inbox();
        for p in &host.patterns {
            self.bus.subscribe(&actor, p.clone(), host.inbox.clone());
        }
        self.bus.subscribe(
            &format!("{}#reply", actor),
            reply_pattern,
            host.inbox.clone(),
        );
        self.agenda.bind_signal(&actor, signal.clone());
        if let Some(aid) = self.agenda.id_of(&actor) {
            let dirty = self.dirty.clone();
            signal.set_scheduler_wake(Rc::new(move || dirty.borrow_mut().wake(aid)));
            let dirty = self.dirty.clone();
            signal.set_unwake(Rc::new(move || dirty.borrow_mut().clear(aid)));
            let dirty = self.dirty.clone();
            signal.set_unbind(Rc::new(move || dirty.borrow_mut().unbind(aid)));
        }
        self.agenda.update(&actor, None, false, false);
        self.hosts.insert(actor, core);
        if host.inbox.has_readable() {
            host.inbox.mark_read();
        }
        Ok(())
    }
    pub fn ask(
        &mut self,
        topic: impl Into<String>,
        payload: Value,
        from: impl Into<String>,
        timeout_ms: Option<u64>,
    ) -> Pending {
        self.try_ask(topic, payload, from, timeout_ms)
            .unwrap_or_else(|error| panic!("{}", error))
    }

    pub fn try_ask(
        &mut self,
        topic: impl Into<String>,
        payload: Value,
        from: impl Into<String>,
        timeout_ms: Option<u64>,
    ) -> Result<Pending> {
        let slot = self.admit_front(topic.into(), payload, from.into(), timeout_ms, None)?;
        Ok(Pending { slot })
    }

    pub fn ask_default(&mut self, topic: impl Into<String>, payload: Value) -> Pending {
        self.ask(topic, payload, "caller", None)
    }

    pub fn ask_with(
        &mut self,
        topic: impl Into<String>,
        payload: Value,
        from: impl Into<String>,
        timeout_ms: Option<u64>,
        pay: impl FnOnce(Completion) + 'static,
    ) {
        self.try_ask_with(topic, payload, from, timeout_ms, pay)
            .unwrap_or_else(|error| panic!("{}", error));
    }

    pub fn try_ask_with(
        &mut self,
        topic: impl Into<String>,
        payload: Value,
        from: impl Into<String>,
        timeout_ms: Option<u64>,
        pay: impl FnOnce(Completion) + 'static,
    ) -> Result<()> {
        self.admit_front(
            topic.into(),
            payload,
            from.into(),
            timeout_ms,
            Some(Box::new(pay)),
        )
        .map(|_slot| ())
    }

    fn admit_front(
        &mut self,
        topic: String,
        payload: Value,
        from: String,
        timeout_ms: Option<u64>,
        pay: Option<Box<dyn FnOnce(Completion)>>,
    ) -> Result<CompletionSlot> {
        if self.state != HostState::Running {
            return Err(EbaError::Closed(
                "cannot ask on a closing/closed runtime".into(),
            ));
        }
        let now = saturating_now(self.clock.as_ref());
        let slot = CompletionSlot::new();
        let wake = self.local.borrow_mut().submit_front(
            topic,
            payload,
            from,
            timeout_ms,
            slot.clone(),
            pay,
            now,
            &mut self.front,
        )?;
        if let Some(inbox) = wake {
            inbox.mark_read();
        }
        Ok(slot)
    }

    pub fn tell(&mut self, topic: impl Into<String>, payload: Value, from: impl Into<String>) {
        assert!(
            self.state != HostState::Closing && self.state != HostState::Closed,
            "runtime is closed"
        );
        let env = make_envelope(MakeEnvelope {
            topic: topic.into(),
            payload,
            from: from.into(),
            id_gen: self.id_gen.as_ref(),
            address: Address::Event,
            cause: None,
            sv: 1,
        })
        .expect("tell envelope");
        self.bus.tell(&env).expect("tell envelope");
    }
    pub fn schedule(&self) -> Schedule {
        let now = saturating_now(self.clock.as_ref());
        let mut schedule = self.agenda.schedule(now);
        let local = self.local.borrow();
        let (local_deadline, local_unobserved) = local.deadline_and_unobserved();
        let deadline = [schedule.next_deadline_ms, local_deadline]
            .into_iter()
            .flatten()
            .min();
        schedule.next_deadline_ms = deadline;
        schedule.ready |= deadline.is_some_and(|deadline| deadline <= now);
        schedule.ready |= local_unobserved;
        let local_work = self.local_work_legal(&local);
        let front = self.front.ready() && !self.orphans_full();
        let ready = local.ready_owner_count() > 0 || local_work || front || self.pending_ready();
        if ready {
            schedule.ready = true;
        }
        if ready || local.size() > 0 || self.front.ready() {
            schedule.is_quiescent = false;
        }
        schedule
    }

    pub fn take_abandoned(&mut self) -> Vec<Envelope> {
        core::mem::take(&mut self.abandoned)
    }

    fn orphans_full(&self) -> bool {
        matches!(self.state, HostState::Running | HostState::Draining)
            && self.abandoned.len() >= DEFAULT_ACTIVE_LIMIT
    }
    pub fn stats(&self) -> RuntimeStats {
        let mut detail = BTreeMap::new();
        let mut t = HostStats {
            active: 0,
            held: 0,
            queued: 0,
            pending: self.local.borrow().wire_count(),
            rejected: 0,
            pending_cancels: 0,
            mailbox: 0,
            local_queued: 0,
            local_running: 0,
        };
        let (local_queued, local_running) = self.local.borrow().counts();
        for (actor, core) in &self.hosts {
            let (local_queued_for_host, local_running_for_host) =
                self.local.borrow().counts_for(actor);
            let s = HostStats {
                active: core.jobs.len(),
                held: core.held.len(),
                queued: core.queue.len(),
                pending: core.leases.size() + self.local.borrow().owner_wire_count(actor),
                rejected: core.rejected_count,
                pending_cancels: core.pending_cancels_len(),
                mailbox: core.mailbox_len(),
                local_queued: local_queued_for_host,
                local_running: local_running_for_host,
            };
            t.active += s.active;
            t.held += s.held;
            t.queued += s.queued;
            t.pending += s.pending;
            t.rejected += s.rejected;
            t.pending_cancels += s.pending_cancels;
            t.mailbox += s.mailbox;
            t.local_queued += s.local_queued;
            t.local_running += s.local_running;
            detail.insert(actor.clone(), s);
        }
        RuntimeStats {
            hosts: self.hosts.len(),
            active: t.active,
            held: t.held,
            queued: t.queued,
            pending: t.pending,
            rejected: t.rejected,
            pending_cancels: t.pending_cancels,
            mailbox: t.mailbox,
            local_queued,
            local_running,
            hosts_detail: detail,
        }
    }
    fn generations_in_use(&self) -> usize {
        self.hosts.len() + self.pending_close.len()
    }

    fn local_work_legal(&self, local: &LocalBook) -> bool {
        matches!(self.state, HostState::Running | HostState::Draining)
            && self.claim.is_some()
            && local.has_work()
    }

    fn pending_ready(&self) -> bool {
        let dirty = self.dirty.borrow();
        dirty.any(|id| self.agenda.is_signalled(id))
    }
    pub fn agenda(&self) -> &Agenda {
        &self.agenda
    }
    pub fn state(&self) -> HostState {
        self.state
    }
    pub fn is_quiescent(&self) -> bool {
        let local = self.local.borrow();
        let local_work = self.local_work_legal(&local);
        self.agenda.ready_size() == 0
            && local.wire_count() == 0
            && !local_work
            && !self.front.ready()
            && !self.pending_ready()
            && self.hosts.values().all(|core| !core.has_work())
    }
}
fn sync_core_parts(agenda: &mut Agenda, actor: &str, core: &Core) {
    if let Some(id) = agenda.id_of(actor) {
        sync_core_id(agenda, id, core);
    }
}

fn sync_core_id(agenda: &mut Agenda, id: u64, core: &Core) {
    let deadline = core.next_deadline_ms();
    let work = core.has_work();
    let active = work || matches!(core.state, HostState::Closing | HostState::Draining);
    agenda.update_id(id, deadline, active, work);
}
