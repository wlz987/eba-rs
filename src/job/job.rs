use crate::envelope::{
    make_envelope, Address, Completion, Envelope, EnvelopeId, IdGen, MakeEnvelope,
};
use crate::errors::{EbaError, Result};
use crate::job::effect::{Effect, Intent};
use crate::job::lease::{Lease, LeaseOptions};
use crate::prelude::*;
use crate::runtime::local::LocalTicket;
use crate::value::{err_payload, ok_payload, Value};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitCondition {
    Timer(u64),
    Durable(u64),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifecycle {
    New,
    Active,
    Delivering,
    Finished,
}
pub struct JobState {
    pub root: Envelope,
    pub max_inflight: usize,
    pub lifecycle: Lifecycle,
    pub held: bool,
    pub replied: bool,
    pub reply_body: Option<Value>,
    pub notified: bool,
    pub(crate) notice: bool,
    pub(crate) local: Option<LocalTicket>,
}
impl JobState {
    pub fn new(root: Envelope, max_inflight: usize) -> Self {
        Self {
            root,
            max_inflight,
            lifecycle: Lifecycle::New,
            held: false,
            replied: false,
            reply_body: None,
            notified: false,
            notice: false,
            local: None,
        }
    }
    pub fn transition(&mut self, to: Lifecycle) {
        let from = self.lifecycle;
        let legal = match from {
            Lifecycle::New => to == Lifecycle::Active,
            Lifecycle::Active => to == Lifecycle::Delivering || to == Lifecycle::Finished,
            Lifecycle::Delivering => to == Lifecycle::Finished,
            Lifecycle::Finished => to == Lifecycle::Finished,
        };
        assert!(legal, "illegal job transition: {:?} -> {:?}", from, to);
        self.lifecycle = to;
    }
    pub fn finished(&self) -> bool {
        self.lifecycle == Lifecycle::Finished
    }
}
pub trait JobHooks {
    fn try_begin(&self, ctx: &mut Context) -> core::result::Result<Vec<Effect>, String> {
        Ok(self.begin(ctx))
    }
    fn try_on_stage_result(
        &self,
        ctx: &mut Context,
        stage: &str,
        completion: Completion,
    ) -> core::result::Result<Vec<Effect>, String> {
        Ok(self.on_stage_result(ctx, stage, completion))
    }
    fn try_on_finished(&self, body: Option<Value>) -> core::result::Result<Vec<Effect>, String> {
        Ok(self.on_finished(body))
    }
    fn try_on_resume(&self, ctx: &mut Context) -> core::result::Result<Vec<Effect>, String> {
        Ok(self.on_resume(ctx))
    }
    fn on_rejected(&self, _root: &Envelope, _reason: &str) -> Vec<Effect> {
        Vec::new()
    }
    fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
        let _ = ctx;
        Vec::new()
    }
    fn on_stage_result(
        &self,
        ctx: &mut Context,
        stage: &str,
        completion: Completion,
    ) -> Vec<Effect> {
        let _ = (ctx, stage, completion);
        Vec::new()
    }
    fn on_finished(&self, body: Option<Value>) -> Vec<Effect> {
        let _ = body;
        Vec::new()
    }
    fn on_resume(&self, ctx: &mut Context) -> Vec<Effect> {
        let _ = ctx;
        Vec::new()
    }
    fn try_on_record_failed(
        &self,
        ctx: &mut Context,
        target: u64,
        error: &EbaError,
    ) -> core::result::Result<Vec<Effect>, String> {
        Ok(self.on_record_failed(ctx, target, error))
    }

    fn on_record_failed(&self, ctx: &mut Context, _target: u64, _error: &EbaError) -> Vec<Effect> {
        if ctx.job.replied {
            ctx.finish(Value::Null)
        } else {
            ctx.finish(err_payload("record_failed"))
        }
        Vec::new()
    }
}
pub struct Job {
    pub state: JobState,
    pub hooks: Box<dyn JobHooks>,
}
impl Job {
    pub fn new(root: Envelope, hooks: Box<dyn JobHooks>, max_inflight: usize) -> Self {
        Self {
            state: JobState::new(root, max_inflight),
            hooks,
        }
    }
    pub fn root(&self) -> &Envelope {
        &self.state.root
    }
    pub fn finished(&self) -> bool {
        self.state.finished()
    }
}
pub type JobFactory = dyn Fn(&Envelope) -> Box<dyn JobHooks>;
pub struct Context<'a> {
    pub job: &'a mut JobState,
    pub effects: Vec<Effect>,
    actor_id: String,
    reply_to: String,
    id_gen: &'a dyn IdGen,
    ask_count: usize,
    pub error: RefCell<Option<String>>,
    resumed_wait: Option<WaitCondition>,
}
impl<'a> Context<'a> {
    pub fn new(
        job: &'a mut JobState,
        actor_id: impl Into<String>,
        reply_to: impl Into<String>,
        id_gen: &'a dyn IdGen,
    ) -> Self {
        Self {
            job,
            effects: Vec::new(),
            actor_id: actor_id.into(),
            reply_to: reply_to.into(),
            id_gen,
            ask_count: 0,
            error: RefCell::new(None),
            resumed_wait: None,
        }
    }
    pub fn root(&self) -> &Envelope {
        &self.job.root
    }
    pub fn finished(&self) -> bool {
        self.effects
            .iter()
            .any(|e| matches!(e, Effect::Finish { .. }))
            || self.job.lifecycle == Lifecycle::Finished
    }
    pub fn push_effect(&mut self, effect: Effect) {
        self.effects.push(effect);
    }
    pub fn take_effects(&mut self) -> Vec<Effect> {
        core::mem::take(&mut self.effects)
    }
    pub fn collect(&mut self, returned: Vec<Effect>) -> Vec<Effect> {
        let mut out = core::mem::take(&mut self.effects);
        out.extend(returned);
        out
    }
    pub fn ask(
        &mut self,
        stage: impl Into<String>,
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
    ) -> Result<Effect> {
        self.ask_from(self.actor_id.clone(), stage, topic, payload, timeout_ms)
    }
    pub fn ask_from(
        &mut self,
        from: impl Into<String>,
        stage: impl Into<String>,
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
    ) -> Result<Effect> {
        let request = make_envelope(MakeEnvelope {
            topic: topic.into(),
            payload,
            from: from.into(),
            id_gen: self.id_gen,
            address: Address::Request {
                reply_to: self.reply_to.clone(),
            },
            cause: self.job.root.header.cause.clone(),
            sv: 1,
        })?;
        self.ask_count += 1;
        Ok(Effect::Ask {
            intent: Intent {
                stage: stage.into(),
                request,
                timeout_ms,
                reply_to: self.reply_to.clone(),
            },
        })
    }
    pub fn request(
        &mut self,
        stage: impl Into<String>,
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
    ) -> Result<EnvelopeId> {
        let effect = self.ask(stage, topic, payload, timeout_ms)?;
        let id = match &effect {
            Effect::Ask { intent } => intent.request.header.id.clone(),
            _ => unreachable!(),
        };
        self.push_effect(effect);
        Ok(id)
    }
    pub fn reply_effect(&self, body: Value) -> Effect {
        if !crate::value::reply_body_is_valid(&body) {
            *self.error.borrow_mut() = Some("reply body must be a result shape".into());
        }
        Effect::Reply { body }
    }
    pub fn finish_effect(&self, body: Value) -> Effect {
        if !crate::value::finish_body_is_valid(&body) {
            *self.error.borrow_mut() = Some("finish body must be a result shape".into());
        }
        Effect::Finish { body }
    }
    pub fn reply(&mut self, body: Value) {
        let e = self.reply_effect(body);
        self.push_effect(e);
    }
    pub fn finish(&mut self, body: Value) {
        let e = self.finish_effect(body);
        self.push_effect(e);
    }
    pub fn tell(&self, topic: impl Into<String>, payload: Value) -> Effect {
        Effect::Tell {
            topic: topic.into(),
            payload,
        }
    }
    pub fn record(&self, topic: impl Into<String>, payload: Value) -> Effect {
        Effect::Record {
            topic: topic.into(),
            payload,
        }
    }
    pub fn barrier(&self, up_to: Option<u64>) -> Effect {
        Effect::Barrier { up_to }
    }
    pub fn timer(&self, deadline_ms: u64) -> Effect {
        Effect::Timer { deadline_ms }
    }
    pub fn close(&self, reason: Option<String>) -> Effect {
        Effect::Close { reason }
    }
    pub fn hold(&mut self, options: LeaseOptions) -> Result<Lease> {
        if !self.effects.is_empty() {
            return Err(EbaError::Other("cannot hold after other effects".into()));
        }
        let lease = Lease::new(options);
        lease.bind(self.job.root.header.id.clone());
        self.push_effect(Effect::Hold {
            lease: lease.clone(),
        });
        Ok(lease)
    }
    pub fn resumed_wait(&self) -> Option<WaitCondition> {
        self.resumed_wait
    }
    pub(crate) fn set_resumed_wait(&mut self, condition: WaitCondition) {
        self.resumed_wait = Some(condition);
    }
    pub fn actor_id(&self) -> &str {
        &self.actor_id
    }
    pub fn reply_to(&self) -> &str {
        &self.reply_to
    }
}
#[derive(Clone)]
pub struct HostOptions {
    pub request_timeout_ms: Option<u64>,
    pub queue_limit: usize,
    pub active_limit: usize,
    pub work_budget: usize,
    pub mailbox_limit: usize,
}
impl Default for HostOptions {
    fn default() -> Self {
        Self {
            request_timeout_ms: None,
            queue_limit: crate::job::DEFAULT_QUEUE_LIMIT,
            active_limit: crate::job::DEFAULT_ACTIVE_LIMIT,
            work_budget: crate::job::DEFAULT_WORK_BUDGET,
            mailbox_limit: crate::job::DEFAULT_MAILBOX_LIMIT,
        }
    }
}
pub struct JobHost {
    pub actor_id: String,
    pub inbox: crate::mail::Inbox,
    pub patterns: Vec<crate::pattern::Pattern>,
    pub make_job: Box<JobFactory>,
}
pub struct Caller {
    pub actor_id: String,
    pub active_limit: usize,
}
impl Caller {
    pub fn new(actor_id: impl Into<String>, active_limit: usize) -> Self {
        Self {
            actor_id: actor_id.into(),
            active_limit,
        }
    }
    pub fn make_call(
        &self,
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
        slot: CompletionSlot,
    ) -> Call {
        Call::new(topic, payload, timeout_ms, slot)
    }
}
#[derive(Clone)]
pub struct CompletionSlot {
    inner: Rc<RefCell<CompletionState>>,
}

enum CompletionState {
    Pending,
    Ready(Completion),
    Taken,
}

impl CompletionSlot {
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(CompletionState::Pending)),
        }
    }

    pub fn settle(&self, completion: Completion) {
        self.settle_once(completion);
    }

    fn settle_once(&self, completion: Completion) -> bool {
        let mut slot = self.inner.borrow_mut();
        if !matches!(*slot, CompletionState::Pending) {
            return false;
        }
        *slot = CompletionState::Ready(completion);
        true
    }

    pub fn take(&self) -> Option<Completion> {
        let mut slot = self.inner.borrow_mut();
        if !matches!(*slot, CompletionState::Ready(_)) {
            return None;
        }
        match core::mem::replace(&mut *slot, CompletionState::Taken) {
            CompletionState::Ready(completion) => Some(completion),
            _ => unreachable!("slot was ready"),
        }
    }

    pub fn peek(&self) -> Option<Completion> {
        match &*self.inner.borrow() {
            CompletionState::Ready(completion) => Some(completion.clone()),
            CompletionState::Pending | CompletionState::Taken => None,
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        matches!(&*self.inner.borrow(), CompletionState::Ready(_))
    }

    pub(crate) fn is_unique(&self) -> bool {
        Rc::strong_count(&self.inner) == 1
    }
}
impl Default for CompletionSlot {
    fn default() -> Self {
        Self::new()
    }
}
type PaySlot = Rc<RefCell<Option<Box<dyn FnOnce(Completion)>>>>;
#[derive(Clone)]
pub struct Call {
    pub from: String,
    pub topic: String,
    pub payload: Value,
    pub timeout_ms: Option<u64>,
    pub request_id: Rc<RefCell<Option<EnvelopeId>>>,
    pub cancelled: Rc<Cell<bool>>,
    pub slot: CompletionSlot,
    pay: PaySlot,
}
impl Call {
    pub fn new(
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
        slot: CompletionSlot,
    ) -> Self {
        Self::new_from("caller", topic, payload, timeout_ms, slot)
    }
    pub fn new_from(
        from: impl Into<String>,
        topic: impl Into<String>,
        payload: Value,
        timeout_ms: Option<u64>,
        slot: CompletionSlot,
    ) -> Self {
        Self {
            topic: topic.into(),
            payload,
            timeout_ms,
            from: from.into(),
            request_id: Rc::new(RefCell::new(None)),
            cancelled: Rc::new(Cell::new(false)),
            slot,
            pay: Rc::new(RefCell::new(None)),
        }
    }
    pub fn on_pay(&self, pay: Box<dyn FnOnce(Completion)>) {
        *self.pay.borrow_mut() = Some(pay);
    }
    pub fn settle(&self, completion: Completion) {
        if !self.slot.settle_once(completion.clone()) {
            return;
        }
        let pay = self.pay.borrow_mut().take();
        if let Some(pay) = pay {
            pay(completion);
        }
    }
}
pub struct FinishJob(pub Value);
impl JobHooks for FinishJob {
    fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
        let _ = ctx;
        vec![Effect::Finish {
            body: ok_payload(self.0.clone()),
        }]
    }
}
