use crate::envelope::{
    make_envelope, Address, Completion, DeliveryTag, Envelope, EnvelopeId, IdGen, MakeEnvelope,
};
use crate::errors::{EbaError, Result};
use crate::job::effect::Intent;
use crate::job::job::CompletionSlot;
use crate::mail::{Bus, Inbox, RequestDelivery};
use crate::prelude::*;
use crate::runtime::front::{Front, ReplyGrant};
use crate::time::safe_deadline;
use crate::trace::{SettleCause, SettleReason, TraceEvent, TraceSink};
use crate::value::{err_payload, Value};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalState {
    Queued,
    Running,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WireMatch {
    Settled,
    Unreadable,
    Unrelated,
}

#[derive(Clone)]
pub(crate) enum LocalRoute {
    Managed {
        actor: String,
        inbox: Inbox,
        tag: u64,
    },
    Wire {
        reply_to: String,
        receipt: Option<RequestDelivery>,
        _reply_grant: Option<Rc<ReplyGrant>>,
    },
}

pub(crate) enum LocalOwner {
    Front {
        slot: CompletionSlot,
        pay: Option<Box<dyn FnOnce(Completion)>>,
    },
    Job {
        host: String,
        job: EnvelopeId,
        stage: String,
    },
}

pub(crate) struct LocalRequest {
    pub id: EnvelopeId,
    pub seq: u64,
    route: LocalRoute,
    pub owner: LocalOwner,
    pub deadline: Option<u64>,
    pub state: LocalState,
    pub claimer: Option<EnvelopeId>,
}

impl LocalRequest {
    pub(crate) fn actor(&self) -> Option<&str> {
        match &self.route {
            LocalRoute::Managed { actor, .. } => Some(actor),
            LocalRoute::Wire { .. } => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct LocalTicket {
    pub id: EnvelopeId,
    pub tag: u64,
    pub claimer: EnvelopeId,
}

#[derive(Default)]
pub(crate) struct OwnerScope {
    requests: BTreeSet<EnvelopeId>,
    completions: VecDeque<(u64, LocalCompletion)>,
}

pub(crate) struct LocalCompletion {
    pub host: String,
    pub job: EnvelopeId,
    pub stage: String,
    pub completion: Completion,
}

pub(crate) struct LocalDispatch {
    completion: Completion,
    pay: Box<dyn FnOnce(Completion)>,
}

impl LocalDispatch {
    pub(crate) fn run(self) {
        (self.pay)(self.completion);
    }
}

pub(crate) struct LocalBook {
    bus: Bus,
    id_gen: Rc<dyn IdGen>,
    hosts: BTreeMap<usize, String>,
    requests: BTreeMap<EnvelopeId, LocalRequest>,
    owned: BTreeMap<String, BTreeMap<EnvelopeId, OwnerScope>>,
    tags: BTreeMap<u64, EnvelopeId>,
    readiness: BTreeMap<u64, (String, EnvelopeId)>,
    cancels: VecDeque<RequestDelivery>,
    dispatch: VecDeque<LocalDispatch>,
    next_tag: Option<u64>,
    next_seq: u64,
    next_pending_key: u64,
    limit: usize,
    trace: Option<TraceSink>,
}

impl LocalBook {
    pub fn new(bus: Bus, id_gen: Rc<dyn IdGen>, limit: usize) -> Self {
        Self {
            bus,
            id_gen,
            hosts: BTreeMap::new(),
            requests: BTreeMap::new(),
            owned: BTreeMap::new(),
            tags: BTreeMap::new(),
            readiness: BTreeMap::new(),
            cancels: VecDeque::new(),
            dispatch: VecDeque::new(),
            next_tag: Some(1),
            next_seq: 0,
            next_pending_key: 1,
            limit,
            trace: None,
        }
    }
    pub(crate) fn attach_trace(&mut self, trace: Option<TraceSink>) {
        self.trace = trace;
    }
    pub fn register_host(&mut self, actor: impl Into<String>, inbox: Inbox) {
        self.hosts.insert(inbox.identity(), actor.into());
    }
    pub fn unregister_host(&mut self, inbox: &Inbox) {
        self.hosts.remove(&inbox.identity());
    }
    pub(crate) fn actor_for_inbox(&self, inbox: &Inbox) -> Option<String> {
        self.hosts.get(&inbox.identity()).cloned()
    }
    pub(crate) fn route_actor(&self, topic: &str) -> Option<(String, Inbox)> {
        let inbox = self.bus.unique_target_inbox(topic)?;
        self.actor_for_inbox(&inbox).map(|actor| (actor, inbox))
    }
    pub(crate) fn mint_seq(&mut self) -> u64 {
        let seq = self.next_seq;
        self.next_seq = seq.wrapping_add(1);
        seq
    }
    pub(crate) fn mint_tag(&mut self) -> Result<u64> {
        let tag = self
            .next_tag
            .ok_or_else(|| EbaError::SeqExhausted("local request tag space exhausted".into()))?;
        self.next_tag = tag.checked_add(1);
        Ok(tag)
    }
    pub(crate) fn over_quota(&self) -> bool {
        self.requests.len() >= self.limit
    }
    pub(crate) fn deadline_at(&self, timeout_ms: Option<u64>, now: u64) -> Result<Option<u64>> {
        timeout_ms
            .map(|timeout| safe_deadline(now.saturating_add(timeout)))
            .transpose()
    }
}

mod accessors;
mod admission;
mod close;
mod expiry;
mod seams;
