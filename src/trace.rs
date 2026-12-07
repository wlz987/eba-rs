use crate::envelope::EnvelopeId;
use crate::job::job::WaitCondition;
use crate::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SettleReason {
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    Resumed,
    RecordFailed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TraceEvent {
    RequestAccepted {
        target: String,
        id: EnvelopeId,
    },
    RequestStarted {
        actor: String,
        id: EnvelopeId,
        job: EnvelopeId,
    },
    RequestSettled {
        id: EnvelopeId,
        reason: SettleReason,
    },
    WaitArmed {
        actor: String,
        job: EnvelopeId,
        condition: WaitCondition,
    },
    WaitConsumed {
        actor: String,
        job: EnvelopeId,
        condition: WaitCondition,
        outcome: WaitOutcome,
    },
    JobExited {
        actor: String,
        job: EnvelopeId,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceTake {
    pub events: Vec<TraceEvent>,
    pub dropped: u64,
}

#[derive(Clone, Copy)]
pub(crate) enum SettleCause {
    Reply,
    Failed,
    Closed,
    HostClosing,
    Cancelled,
}

impl SettleCause {
    pub(crate) fn reason(self, body: Option<&crate::value::Value>) -> SettleReason {
        use crate::value::Value;
        match (self, body) {
            (SettleCause::Closed | SettleCause::HostClosing, _) => SettleReason::Closed,
            (SettleCause::Cancelled, _) => SettleReason::Cancelled,
            (SettleCause::Failed, _) => SettleReason::Failed,
            (SettleCause::Reply, None) => SettleReason::TimedOut,
            (SettleCause::Reply, Some(body)) => match body.get("ok") {
                Some(Value::Bool(true)) => SettleReason::Succeeded,
                _ => SettleReason::Failed,
            },
        }
    }
}

pub(crate) struct Trace {
    capacity: usize,
    events: VecDeque<TraceEvent>,
    dropped: u64,
}

impl Trace {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity,
            events: VecDeque::new(),
            dropped: 0,
        }
    }

    pub(crate) fn push(&mut self, event: TraceEvent) {
        if self.events.len() >= self.capacity {
            self.events.pop_front();
            self.dropped = self.dropped.saturating_add(1);
        }
        self.events.push_back(event);
    }

    pub(crate) fn take(&mut self) -> TraceTake {
        TraceTake {
            events: self.events.drain(..).collect(),
            dropped: core::mem::take(&mut self.dropped),
        }
    }
}

pub(crate) struct TraceSink {
    ring: Rc<RefCell<Trace>>,
}

impl TraceSink {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            ring: Rc::new(RefCell::new(Trace::new(capacity))),
        }
    }

    pub(crate) fn record(&self, make: impl FnOnce() -> TraceEvent) {
        self.ring.borrow_mut().push(make());
    }

    pub(crate) fn take(&self) -> TraceTake {
        self.ring.borrow_mut().take()
    }
}

impl Clone for TraceSink {
    fn clone(&self) -> Self {
        Self {
            ring: self.ring.clone(),
        }
    }
}
