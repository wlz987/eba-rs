use super::Core;
use crate::envelope::{Address, EnvelopeId};
use crate::errors::{EbaError, Result};
use crate::job::effect::{Effect, Intent};
use crate::job::job::Lifecycle;
use crate::job::lease::Lease;
use crate::pattern::validate_topic;
use crate::prelude::*;
use crate::time::safe_deadline;
use crate::value::{finish_body_is_valid, reply_body_is_valid, Value};

pub(super) struct Decision {
    pub(super) actions: Vec<Action>,
    pub(super) reply: Option<Value>,
    pub(super) next: Next,
}

#[allow(clippy::large_enum_variant)]
pub(super) enum Action {
    Ask {
        intent: Intent,
        deadline: Option<u64>,
    },
    Hold {
        lease: Lease,
    },
    Settle {
        lease: Lease,
        body: Value,
    },
    Revoke {
        lease: Lease,
        error: Option<String>,
    },
    Tell {
        topic: String,
        payload: Value,
    },
    Record {
        topic: String,
        payload: Value,
    },
    Close,
}

pub(super) enum Next {
    Continue,
    Exit { body: Option<Value> },
    Wait { checkpoint: Checkpoint },
}

pub(super) enum Checkpoint {
    Timer(u64),
    Durable(Option<u64>),
}

impl Core {
    pub(super) fn prepare_decision(
        &self,
        job_id: &EnvelopeId,
        effects: Vec<Effect>,
        now: u64,
    ) -> Result<Decision> {
        let job = self.jobs.get(job_id).map(|job| &job.state);
        let request =
            job.is_some_and(|job| matches!(job.root.header.address, Address::Request { .. }));
        let mut answered = job.is_some_and(|job| job.replied);
        let already_held = job.is_some_and(|job| job.held);
        let mut held = false;
        let mut asks = self.leases.count(job_id) + self.local_count_owner(job_id);
        let mut records = 0;
        let mut actions = Vec::new();
        let mut reply = None;
        let mut exit = None;
        let mut checkpoint = None;
        let mut remaining = effects.into_iter().enumerate();

        for (index, effect) in remaining.by_ref() {
            match effect {
                Effect::Ask { intent } => {
                    if held {
                        return Err(EbaError::Other("cannot ask after hold".into()));
                    }
                    if exit.is_some() {
                        return Err(EbaError::Other("cannot ask after finish".into()));
                    }
                    if job.is_some_and(|job| asks >= job.max_inflight) {
                        return Err(EbaError::Other("maxInflight exhausted".into()));
                    }
                    asks += 1;
                    let deadline = intent
                        .timeout_ms
                        .or(self.timeout)
                        .map(|timeout| safe_deadline(now.saturating_add(timeout)))
                        .transpose()?;
                    actions.push(Action::Ask { intent, deadline });
                }
                Effect::Reply { body } => {
                    if held || already_held {
                        return Err(EbaError::Other("job already held".into()));
                    }
                    if answered {
                        return Err(EbaError::Other("root already replied".into()));
                    }
                    if job.is_some() && !request {
                        return Err(EbaError::Other("root is not a request".into()));
                    }
                    if !reply_body_is_valid(&body) {
                        return Err(EbaError::Other("invalid result body".into()));
                    }
                    reply = Some(body);
                    answered = true;
                }
                Effect::Finish { body } => {
                    if held || already_held {
                        return Err(EbaError::Other("job already held".into()));
                    }
                    if !finish_body_is_valid(&body) {
                        return Err(EbaError::Other("invalid result body".into()));
                    }
                    if exit.is_some() {
                        continue;
                    }
                    if body == Value::Null {
                        exit = Some(None);
                    } else if request {
                        if answered {
                            return Err(EbaError::Other("root already replied".into()));
                        }
                        reply = Some(body);
                        answered = true;
                        exit = Some(None);
                    } else {
                        exit = Some(Some(body));
                    }
                }
                Effect::Hold { lease } => {
                    if held || already_held {
                        return Err(EbaError::Other("job already held".into()));
                    }
                    if index != 0 {
                        return Err(EbaError::Other("cannot hold after other effects".into()));
                    }
                    if let Some(job) = job {
                        if !request {
                            return Err(EbaError::Other("root is not a request".into()));
                        }
                        if job.lifecycle != Lifecycle::Active {
                            return Err(EbaError::Other("job already finished".into()));
                        }
                    }
                    if answered {
                        return Err(EbaError::Other("root already replied".into()));
                    }
                    if asks != 0 {
                        return Err(EbaError::Other("cannot hold with pending requests".into()));
                    }
                    held = true;
                    actions.push(Action::Hold { lease });
                }
                Effect::Settle { lease, body } => {
                    if answered {
                        return Err(EbaError::Other("root already replied".into()));
                    }
                    check_lease(job_id, &lease)?;
                    if lease.is_closed() {
                        return Err(EbaError::LeasePending("lease closed".into()));
                    }
                    let prior = lease_write(&actions, &lease);
                    if lease.is_aborted() || matches!(prior, Some(Action::Revoke { .. })) {
                        continue;
                    }
                    if lease.is_settled() || prior.is_some() {
                        return Err(EbaError::LeasePending("lease already settled".into()));
                    }
                    if !reply_body_is_valid(&body) {
                        return Err(EbaError::Other("invalid result body".into()));
                    }
                    actions.push(Action::Settle { lease, body });
                }
                Effect::Revoke { lease, error } => {
                    if answered {
                        return Err(EbaError::Other("root already replied".into()));
                    }
                    check_lease(job_id, &lease)?;
                    if !lease.is_closed()
                        && !lease.is_settled()
                        && lease_write(&actions, &lease).is_none()
                    {
                        actions.push(Action::Revoke { lease, error });
                    }
                }
                Effect::Tell { topic, payload } => {
                    validate_topic(&topic)?;
                    actions.push(Action::Tell { topic, payload });
                }
                Effect::Record { topic, payload } => {
                    validate_topic(&topic)?;
                    records += 1;
                    actions.push(Action::Record { topic, payload });
                }
                Effect::Close { .. } => {
                    actions.push(Action::Close);
                }
                Effect::Timer { deadline_ms } => {
                    if remaining.next().is_some() {
                        return Err(EbaError::Other("checkpoint must be last".into()));
                    }
                    checkpoint = Some(Checkpoint::Timer(safe_deadline(deadline_ms)?));
                    break;
                }
                Effect::Barrier { up_to } => {
                    if let Some(target) = up_to {
                        let projected = if records == 0 {
                            self.records.last_seq()
                        } else {
                            self.records.next_seq().saturating_add(records - 1)
                        };
                        if target > projected {
                            return Err(EbaError::Other(format!(
                                "barrier target beyond recorded seq: {} > {}",
                                target, projected
                            )));
                        }
                    }
                    if remaining.next().is_some() {
                        return Err(EbaError::Other("checkpoint must be last".into()));
                    }
                    checkpoint = Some(Checkpoint::Durable(up_to));
                    break;
                }
            }
        }

        if let Some(Action::Hold { lease }) = actions.first() {
            check_lease(job_id, lease)?;
            if let Some(deadline) = lease.deadline_ms() {
                safe_deadline(deadline)?;
            }
        }

        let next = if let Some(body) = exit {
            actions.retain(|action| !matches!(action, Action::Ask { .. }));
            Next::Exit { body }
        } else if let Some(checkpoint) = checkpoint {
            Next::Wait { checkpoint }
        } else {
            Next::Continue
        };
        Ok(Decision {
            actions,
            reply,
            next,
        })
    }
}

fn check_lease(job_id: &EnvelopeId, lease: &Lease) -> Result<()> {
    if lease.is_bound_to(job_id) {
        Ok(())
    } else {
        Err(EbaError::Other("lease was not issued for this job".into()))
    }
}

fn lease_write<'a>(actions: &'a [Action], lease: &Lease) -> Option<&'a Action> {
    actions.iter().find(|action| {
        matches!(
            action,
            Action::Settle { lease: issued, .. } | Action::Revoke { lease: issued, .. }
                if lease.shares_slot(issued)
        )
    })
}
