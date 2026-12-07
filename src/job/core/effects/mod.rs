use crate::job::job::WaitCondition;

use super::decision::{Action, Checkpoint, Decision, Next};
use super::Core;
use crate::envelope::{make_envelope, Address, Envelope, EnvelopeId, MakeEnvelope};
use crate::errors::{EbaError, Result};
use crate::job::effect::Effect;
use crate::job::lease::Lease;
use crate::mail::Bus;
use crate::prelude::*;
use crate::value::{err_payload, Value};

impl Core {
    pub(super) fn notify_finished(
        &mut self,
        job_id: &EnvelopeId,
        body: Option<Value>,
        bus: &Bus,
        pinned: u64,
    ) {
        if self.jobs.get(job_id).is_some_and(|j| j.state.notified) {
            return;
        }
        let effects = {
            let Some(job) = self.jobs.get_mut(job_id) else {
                return;
            };
            job.state.notified = true;
            match job.hooks.try_on_finished(body) {
                Ok(e) => e,
                Err(message) => {
                    self.pending_error.get_or_insert(EbaError::Other(message));
                    Vec::new()
                }
            }
        };
        self.apply_finished_effects(job_id, effects, bus, pinned);
    }
    pub(super) fn apply_finished_effects(
        &mut self,
        job_id: &EnvelopeId,
        effects: Vec<Effect>,
        bus: &Bus,
        pinned: u64,
    ) {
        if let Some(other) = effects.iter().find(|effect| {
            !matches!(
                effect,
                Effect::Tell { .. } | Effect::Record { .. } | Effect::Close { .. }
            )
        }) {
            self.pending_error.get_or_insert_with(|| {
                EbaError::Other(format!("unsupported onFinished effect: {}", other.kind()))
            });
            return;
        }
        self.apply_effects(job_id, effects, bus, pinned);
    }
    pub(super) fn suppress_silent(&self, job_id: &EnvelopeId) -> bool {
        let self_reply = self.jobs.get(job_id).is_some_and(|j| {
            matches!(
                &j.state.root.header.address,
                Address::Request { reply_to } if reply_to == &self.reply_to
            )
        });
        self_reply && !self.leases.holds(job_id)
    }
    pub(super) fn commit_hook(
        &mut self,
        job_id: &EnvelopeId,
        decision: Result<Vec<Effect>>,
        bus: &Bus,
        pinned: u64,
    ) {
        match decision {
            Ok(effects) => {
                self.apply_effects(job_id, effects, bus, pinned);
                self.finalize_if_idle(job_id, bus, pinned);
            }
            Err(error) => self.fail_effects(job_id, error, bus, pinned),
        }
    }

    pub(super) fn finalize_if_idle(&mut self, job_id: &EnvelopeId, bus: &Bus, pinned: u64) {
        let Some(job) = self.jobs.get(job_id) else {
            return;
        };
        if !job.state.held
            && !self.has_continuation(job_id)
            && self.leases.count(job_id) == 0
            && self.local_count_owner(job_id) == 0
        {
            self.exit_job(job_id, None, false, bus, pinned);
        }
    }

    fn exit_job(
        &mut self,
        job_id: &EnvelopeId,
        body: Option<Value>,
        explicit: bool,
        bus: &Bus,
        pinned: u64,
    ) {
        self.reply_silent(job_id, bus, explicit);
        let body = body.or_else(|| {
            self.jobs
                .get(job_id)
                .and_then(|job| job.state.reply_body.clone())
        });
        self.notify_finished(job_id, body, bus, pinned);
        self.remove_job(job_id);
    }

    fn reply_silent(&mut self, job_id: &EnvelopeId, bus: &Bus, explicit: bool) {
        let unanswered = self.jobs.get(job_id).is_some_and(|job| {
            matches!(job.state.root.header.address, Address::Request { .. }) && !job.state.replied
        });
        if unanswered && (explicit || !self.suppress_silent(job_id)) {
            self.reply_once(job_id, err_payload("job_silent"), bus);
        }
    }

    fn reply_once(&mut self, job_id: &EnvelopeId, body: Value, bus: &Bus) {
        let Some(job) = self.jobs.get_mut(job_id) else {
            return;
        };
        if job.state.replied {
            return;
        }
        job.state.replied = true;
        job.state.reply_body = Some(body.clone());
        if !self.local_settle(job_id, Some(body.clone())) {
            let result = self.make_result(job_id, body);
            self.settle_reply(bus, result);
        }
    }

    pub(super) fn settle_reply(&mut self, bus: &Bus, result: Envelope) {
        if let Err(error) = self.mailbox.send(bus, result) {
            self.pending_error.get_or_insert(error);
        }
    }
    pub(super) fn fail_effects(
        &mut self,
        job_id: &EnvelopeId,
        error: EbaError,
        bus: &Bus,
        pinned: u64,
    ) {
        self.pending_error.get_or_insert_with(|| error.clone());
        let detail = Value::Map(BTreeMap::from([(
            "message".into(),
            Value::Str(format!("{}", error)),
        )]));
        let body = crate::value::err_payload_detail("job_failed", detail);
        if self
            .jobs
            .get(job_id)
            .is_some_and(|job| matches!(job.state.root.header.address, Address::Request { .. }))
        {
            self.reply_once(job_id, body.clone(), bus);
        }
        self.notify_finished(job_id, Some(body), bus, pinned);
        self.remove_job(job_id);
    }

    pub(super) fn reject_root(&mut self, bus: &Bus, root: &Envelope, reason: &str) {
        if self.local_reject(root, reason) {
            return;
        }
        let topic = match &root.header.address {
            Address::Request { reply_to } => reply_to.clone(),
            _ => return,
        };
        match make_envelope(MakeEnvelope {
            topic,
            payload: err_payload(reason),
            from: self.actor_id.clone(),
            id_gen: self.id_gen.as_ref(),
            address: Address::Result {
                correlation_id: root.header.id.clone(),
            },
            cause: Some(root.header.id.clone()),
            sv: 1,
        }) {
            Ok(result) => self.settle_reply(bus, result),
            Err(error) => {
                self.pending_error.get_or_insert(error);
            }
        }
    }
    pub(super) fn apply_effects(
        &mut self,
        job_id: &EnvelopeId,
        effects: Vec<Effect>,
        bus: &Bus,
        pinned: u64,
    ) {
        let now = self.live_now(pinned);
        let decision = self
            .prepare_decision(job_id, effects, now)
            .and_then(|decision| self.apply_decision(job_id, decision, bus, now, pinned));
        if let Err(error) = decision {
            self.fail_effects(job_id, error, bus, pinned);
        }
    }

    fn apply_decision(
        &mut self,
        job_id: &EnvelopeId,
        decision: Decision,
        bus: &Bus,
        now: u64,
        pinned: u64,
    ) -> Result<()> {
        let Decision {
            actions,
            reply,
            next,
        } = decision;
        let closing = self.apply_actions(job_id, actions, bus, now, pinned)?;
        if let Some(body) = reply {
            self.reply_once(job_id, body, bus);
        }
        match next {
            Next::Continue => {}
            Next::Exit { body } => self.exit_job(job_id, body, true, bus, pinned),
            Next::Wait { checkpoint } => {
                let condition = match checkpoint {
                    Checkpoint::Timer(deadline) => WaitCondition::Timer(deadline),
                    Checkpoint::Durable(up_to) => {
                        let _ = self.records.settle();
                        WaitCondition::Durable(up_to.unwrap_or_else(|| self.records.last_seq()))
                    }
                };
                self.arm_continuation(job_id, condition);
            }
        }
        if closing {
            self.reply_silent(job_id, bus, false);
        }
        Ok(())
    }

    fn apply_actions(
        &mut self,
        job_id: &EnvelopeId,
        actions: Vec<Action>,
        bus: &Bus,
        now: u64,
        pinned: u64,
    ) -> Result<bool> {
        let mut closing = false;
        for action in actions {
            match action {
                Action::Ask { intent, deadline } => {
                    let reply_to = match &intent.request.header.address {
                        Address::Request { reply_to } => reply_to,
                        _ => {
                            let error = EbaError::EnvelopeBuild(format!(
                                "ask envelope must be a request, got {}",
                                intent.request.header.address.kind()
                            ));
                            if self.local_reject_job(&intent, job_id, &error) {
                                continue;
                            }
                            return Err(error);
                        }
                    };
                    match self.local_ask(&intent, job_id, deadline, now) {
                        Ok(true) => continue,
                        Ok(false) => {}
                        Err(error) if self.local_reject_job(&intent, job_id, &error) => continue,
                        Err(error) => return Err(error),
                    }
                    let req_id = &intent.request.header.id;
                    if self.local_has_id(req_id) {
                        return Err(EbaError::EnvelopeBuild(format!(
                            "duplicate request id: {}",
                            req_id
                        )));
                    }
                    self.leases.validate_new_id(req_id)?;
                    let delivery = match bus.publish_request(&intent.request) {
                        Ok(delivery) => delivery,
                        Err(error) if self.local_reject_job(&intent, job_id, &error) => continue,
                        Err(error) => return Err(error),
                    };
                    let deadline = if delivery.is_some() {
                        deadline
                    } else {
                        Some(now)
                    };
                    let lease = Lease::new(crate::job::lease::LeaseOptions {
                        deadline_ms: deadline,
                        budget_ms: None,
                    });
                    self.leases.submit(
                        req_id.clone(),
                        lease,
                        job_id.clone(),
                        intent.stage.clone(),
                        deadline,
                        reply_to.to_string(),
                        Some(req_id.clone()),
                    )?;
                    let wake_inbox = delivery.as_ref().map(|d| d.inbox.clone());
                    self.leases.bind_delivery(req_id, delivery);
                    if let Some(inbox) = wake_inbox {
                        inbox.mark_read();
                    }
                }
                Action::Hold { lease } => {
                    if let Some(job) = self.jobs.get_mut(job_id) {
                        job.state.held = true;
                    }
                    self.held.insert(job_id.clone(), lease);
                }
                Action::Settle { lease, body } => lease.settle(body)?,
                Action::Revoke { lease, error } => {
                    let _ = lease.revoke(error.unwrap_or_else(|| "cancelled".into()));
                }
                Action::Tell { topic, payload } => {
                    let built = make_envelope(MakeEnvelope {
                        topic,
                        payload,
                        from: self.actor_id.clone(),
                        id_gen: self.id_gen.as_ref(),
                        address: Address::Event,
                        cause: None,
                        sv: 1,
                    });
                    let sent = built.and_then(|env| bus.tell(&env).map(|_| ()));
                    if let Err(error) = sent {
                        return Err(EbaError::Delivery(format!("tell effect failed: {}", error)));
                    }
                }
                Action::Record { topic, payload } => {
                    let envelope = make_envelope(MakeEnvelope {
                        topic,
                        payload,
                        from: self.actor_id.clone(),
                        id_gen: self.id_gen.as_ref(),
                        address: Address::Event,
                        cause: None,
                        sv: 1,
                    })?;
                    if self
                        .records
                        .record_checked(&envelope, self.live_now(pinned))?
                        .is_none()
                    {
                        self.records.drain()?;
                        if self
                            .records
                            .record_checked(&envelope, self.live_now(pinned))?
                            .is_none()
                        {
                            return Err(EbaError::Backpressure("record ring full".into()));
                        }
                    }
                }
                Action::Close => {
                    self.close_requested = true;
                    closing = true;
                }
            }
        }
        Ok(closing)
    }

    pub(super) fn make_result(&self, job_id: &EnvelopeId, body: Value) -> Envelope {
        let topic = self
            .jobs
            .get(job_id)
            .and_then(|job| match &job.state.root.header.address {
                Address::Request { reply_to } => Some(reply_to.clone()),
                _ => None,
            })
            .unwrap_or_else(|| crate::SYS_REPLY.to_string());
        make_envelope(MakeEnvelope {
            topic,
            payload: body,
            from: self.actor_id.clone(),
            id_gen: self.id_gen.as_ref(),
            address: Address::Result {
                correlation_id: job_id.clone(),
            },
            cause: Some(job_id.clone()),
            sv: 1,
        })
        .expect("make result envelope")
    }
}
