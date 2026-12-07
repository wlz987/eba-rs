use crate::envelope::{Envelope, EnvelopeId, IdGen};
use crate::job::effect::Effect;
use crate::job::job::Context;
use crate::job::job::{Job, JobHooks};
use crate::job::lease::Lease;
use crate::job::lease_registry::LeaseRegistry;
use crate::mail::Bus;
use crate::notify::Signal;
use crate::prelude::*;
use crate::record::RecordLog;
use crate::runtime::local::{LocalBook, LocalCompletion, LocalTicket};
use crate::time::Clock;
use crate::trace::TraceSink;
use crate::value::Value;
mod close;
mod continuation;
mod decision;
mod effects;
mod lease;
mod pump;

fn run_hook<F>(
    job: &mut Job,
    actor_id: String,
    reply_to: String,
    id_gen: &dyn IdGen,
    hook: F,
) -> crate::errors::Result<Vec<Effect>>
where
    F: FnOnce(&dyn JobHooks, &mut Context) -> core::result::Result<Vec<Effect>, String>,
{
    let (result, builder_error) = {
        let mut ctx = Context::new(&mut job.state, actor_id, reply_to, id_gen);
        let result = hook(job.hooks.as_ref(), &mut ctx);
        let error = ctx.error.borrow().clone();
        (result, error)
    };
    match (result, builder_error) {
        (Err(error), _) | (Ok(_), Some(error)) => Err(crate::errors::EbaError::Other(error)),
        (Ok(effects), None) => Ok(effects),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HostState {
    Running,
    Draining,
    Closing,
    Closed,
}
pub struct Core {
    pub actor_id: String,
    pub signal: Rc<Signal>,
    pub sub: crate::mail::Inbox,
    reader: Option<crate::mail::Receiver>,
    pub make_job: Box<crate::job::job::JobFactory>,
    pub queue: VecDeque<Envelope>,
    pub jobs: BTreeMap<EnvelopeId, Job>,
    pub held: BTreeMap<EnvelopeId, Lease>,
    pub leases: LeaseRegistry,
    pub records: RecordLog,
    pub mailbox: crate::job::mailbox::Mailbox,
    pub buried: Vec<Envelope>,
    continuations: BTreeMap<u64, continuation::Continuation>,
    next_continuation: u64,
    pub cancel_pending: BTreeSet<EnvelopeId>,
    pub state: HostState,
    pub phase: usize,
    pub clock: Option<Rc<dyn Clock>>,
    pub work_budget: usize,
    pub queue_limit: usize,
    pub active_limit: usize,
    pub timeout: Option<u64>,
    pub rejected_count: usize,
    pub abandoned: Vec<Envelope>,
    pub close_requested: bool,
    pub id_gen: Rc<dyn IdGen>,
    pub reply_to: String,
    pub host_id: u64,
    pub pending_error: Option<crate::errors::EbaError>,
    local: Option<Rc<RefCell<LocalBook>>>,
    trace: Option<TraceSink>,
}
impl Core {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        actor_id: impl Into<String>,
        inbox: crate::mail::Inbox,
        make_job: Box<crate::job::job::JobFactory>,
        signal: Rc<Signal>,
        records: RecordLog,
        id_gen: Rc<dyn IdGen>,
        host_id: u64,
    ) -> Self {
        Self {
            actor_id: actor_id.into(),
            signal,
            sub: inbox,
            reader: None,
            make_job,
            queue: VecDeque::new(),
            jobs: BTreeMap::new(),
            held: BTreeMap::new(),
            leases: LeaseRegistry::new(),
            records,
            mailbox: crate::job::mailbox::Mailbox::new(crate::job::DEFAULT_MAILBOX_LIMIT),
            buried: Vec::new(),
            continuations: BTreeMap::new(),
            next_continuation: 0,
            cancel_pending: BTreeSet::new(),
            state: HostState::Running,
            phase: 0,
            clock: None,
            work_budget: crate::job::DEFAULT_WORK_BUDGET,
            queue_limit: crate::job::DEFAULT_QUEUE_LIMIT,
            active_limit: crate::job::DEFAULT_ACTIVE_LIMIT,
            timeout: None,
            rejected_count: 0,
            abandoned: Vec::new(),
            close_requested: false,
            id_gen,
            reply_to: String::new(),
            host_id,
            pending_error: None,
            local: None,
            trace: None,
        }
    }
    pub(crate) fn bind_runtime_inbox(&mut self) {
        self.reader = Some(self.sub.bind_runtime_signal(self.signal.clone()));
    }
    pub(crate) fn attach_local(&mut self, local: Rc<RefCell<LocalBook>>) {
        self.local = Some(local);
    }
    pub(crate) fn attach_trace(&mut self, trace: Option<TraceSink>) {
        self.trace = trace;
    }
    pub(crate) fn trace(&self) -> Option<&TraceSink> {
        self.trace.as_ref()
    }
    pub fn attach_clock(&mut self, clock: Rc<dyn Clock>) {
        self.clock = Some(clock);
    }
    pub fn live_now(&self, pinned: u64) -> u64 {
        self.clock.as_ref().map(|c| c.now_ms()).unwrap_or(pinned)
    }
    pub fn next_held_deadline_ms(&self) -> Option<u64> {
        self.held
            .values()
            .filter(|l| !l.is_closed() && !l.is_settled())
            .filter_map(|l| l.deadline_ms())
            .min()
    }
    pub fn next_deadline_ms(&self) -> Option<u64> {
        [
            self.leases.next_deadline_ms(),
            self.next_held_deadline_ms(),
            self.next_timer_ms(),
        ]
        .into_iter()
        .flatten()
        .min()
    }
    fn local_book(&self) -> Option<Rc<RefCell<LocalBook>>> {
        self.local.clone()
    }

    pub(crate) fn local_is_tagged(&self, envelope: &Envelope) -> bool {
        self.local
            .as_ref()
            .is_some_and(|book| book.borrow().is_tagged(envelope))
    }

    pub(crate) fn local_claim(
        &mut self,
        envelope: &Envelope,
        target: &str,
        job_id: &EnvelopeId,
        now: u64,
    ) -> Option<LocalTicket> {
        let book = self.local_book()?;
        let claimed = book.borrow_mut().claim(envelope, target, job_id, now);
        claimed
    }

    pub(crate) fn local_ask(
        &mut self,
        intent: &crate::job::effect::Intent,
        job_id: &EnvelopeId,
        deadline: Option<u64>,
        now: u64,
    ) -> crate::errors::Result<bool> {
        let Some(book) = self.local_book() else {
            return Ok(false);
        };
        let wake = book.borrow_mut().admit_job(
            intent,
            self.actor_id.clone(),
            job_id.clone(),
            deadline,
            now,
        )?;
        if let Some(inbox) = wake {
            inbox.mark_read();
        }
        Ok(true)
    }

    pub(crate) fn local_owner_wire_count(&self) -> usize {
        self.local
            .as_ref()
            .map(|book| book.borrow().owner_wire_count(&self.actor_id))
            .unwrap_or(0)
    }

    pub(crate) fn local_read_wire(
        &self,
        envelope: &Envelope,
    ) -> crate::errors::Result<Option<LocalCompletion>> {
        let Some(book) = self.local_book() else {
            return Ok(None);
        };
        let taken = book
            .borrow_mut()
            .settle_child_wire(&self.actor_id, envelope);
        taken
    }

    pub(super) fn abandon_result(&mut self, result: &Envelope, error: crate::errors::EbaError) {
        self.abandoned.push(result.clone());
        if !matches!(error, crate::errors::EbaError::UnreadableResult(_)) {
            self.pending_error.get_or_insert(error);
        }
    }

    pub(crate) fn local_settle_buried_wire(
        &mut self,
        envelope: &Envelope,
        bus: &Bus,
        pinned: u64,
    ) -> bool {
        let Some(book) = self.local_book() else {
            return false;
        };
        let taken = book.borrow_mut().buried_wire(&self.actor_id, envelope);
        taken.is_some_and(|item| self.resume_owned(item, bus, pinned))
    }

    pub(crate) fn resume_owned(&mut self, item: LocalCompletion, bus: &Bus, pinned: u64) -> bool {
        self.resume_stage(&item.job, &item.stage, item.completion, bus, pinned)
    }

    pub(crate) fn local_reject_job(
        &self,
        intent: &crate::job::effect::Intent,
        job_id: &EnvelopeId,
        error: &crate::errors::EbaError,
    ) -> bool {
        self.local.as_ref().is_some_and(|book| {
            book.borrow_mut()
                .reject_job(intent, &self.actor_id, job_id, error)
        })
    }

    pub(crate) fn local_settle(&mut self, job_id: &EnvelopeId, body: Option<Value>) -> bool {
        let Some(book) = self.local_book() else {
            return false;
        };
        let Some(ticket) = self
            .jobs
            .get(job_id)
            .and_then(|job| job.state.local.clone())
        else {
            return false;
        };
        book.borrow_mut().settle(&ticket, body);
        true
    }

    pub(crate) fn local_has_id(&self, id: &EnvelopeId) -> bool {
        self.local
            .as_ref()
            .is_some_and(|book| book.borrow().has_id(id))
    }

    pub(crate) fn local_count_owner(&self, job_id: &EnvelopeId) -> usize {
        self.local
            .as_ref()
            .map(|book| book.borrow().count_owner(&self.actor_id, job_id))
            .unwrap_or(0)
    }

    pub(crate) fn local_reject(&mut self, envelope: &Envelope, reason: &str) -> bool {
        let Some(book) = self.local_book() else {
            return false;
        };
        let rejected = book.borrow_mut().reject(envelope, reason);
        rejected
    }

    pub(crate) fn local_cancel_owner(&mut self, job_id: &EnvelopeId) {
        if let Some(book) = self.local_book() {
            book.borrow_mut().cancel_owner(&self.actor_id, job_id);
        }
    }

    pub(crate) fn local_close_target(&mut self, target: &str, reason: &str) {
        if let Some(book) = self.local_book() {
            book.borrow_mut().close_target(target, reason);
        }
    }
}
