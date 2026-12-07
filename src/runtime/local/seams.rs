use super::*;

impl LocalBook {
    pub(crate) fn record_started(record: &LocalRequest, job_id: &EnvelopeId, trace: &TraceSink) {
        let Some(actor) = record.actor() else {
            return;
        };
        let actor = actor.to_string();
        trace.record(|| TraceEvent::RequestStarted {
            actor,
            id: record.id.clone(),
            job: job_id.clone(),
        });
    }

    pub(crate) fn record_accepted(&self, target: &str, id: &EnvelopeId) {
        let Some(trace) = self.trace.as_ref() else {
            return;
        };
        trace.record(|| TraceEvent::RequestAccepted {
            target: target.to_string(),
            id: id.clone(),
        });
    }

    pub fn is_tagged(&self, envelope: &Envelope) -> bool {
        envelope.local_tag().is_some()
    }

    pub fn has_id(&self, id: &EnvelopeId) -> bool {
        self.requests.contains_key(id)
    }

    pub fn claim(
        &mut self,
        envelope: &Envelope,
        target: &str,
        job_id: &EnvelopeId,
        now: u64,
    ) -> Option<LocalTicket> {
        let tag = envelope.local_tag()?;
        let id = self.tags.get(&tag)?.clone();
        let expired = {
            let record = self.requests.get(&id)?;
            if record.actor() != Some(target) || record.state != LocalState::Queued {
                return None;
            }
            record.deadline.is_some_and(|deadline| deadline <= now)
        };
        if expired {
            self.settle_op(&id, None, SettleCause::Reply);
            return None;
        }
        let record = self.requests.get_mut(&id)?;
        record.state = LocalState::Running;
        record.claimer = Some(job_id.clone());
        if let Some(trace) = self.trace.as_ref() {
            Self::record_started(record, job_id, trace);
        }
        Some(LocalTicket {
            id,
            tag,
            claimer: job_id.clone(),
        })
    }

    pub fn settle(&mut self, ticket: &LocalTicket, body: Option<Value>) -> bool {
        let Some(record) = self.requests.get(&ticket.id) else {
            return false;
        };
        if record.state != LocalState::Running || record.claimer.as_deref() != Some(&ticket.claimer)
        {
            return false;
        }
        if self.tags.get(&ticket.tag) != Some(&ticket.id) {
            return false;
        }
        self.settle_op(&ticket.id, body, SettleCause::Reply);
        true
    }

    pub(crate) fn wire_identity(&self, envelope: &Envelope) -> Option<&LocalRequest> {
        let id = envelope.correlation_id()?;
        let record = self.requests.get(id)?;
        let LocalRoute::Wire { reply_to, .. } = &record.route else {
            return None;
        };
        (envelope.header.topic == *reply_to
            && envelope.header.cause.as_deref() == Some(id.as_str()))
        .then_some(record)
    }

    pub(crate) fn settle_wire(&mut self, envelope: &Envelope) -> WireMatch {
        let Some(record) = self.wire_identity(envelope) else {
            return WireMatch::Unrelated;
        };
        if !matches!(record.owner, LocalOwner::Front { .. }) {
            return WireMatch::Unrelated;
        }
        if envelope.payload == Value::Null {
            return WireMatch::Unreadable;
        }
        let id = record.id.clone();
        self.settle_op(&id, Some(envelope.payload.clone()), SettleCause::Reply);
        WireMatch::Settled
    }

    pub fn reject(&mut self, envelope: &Envelope, reason: &str) -> bool {
        let Some(tag) = envelope.local_tag() else {
            return false;
        };
        let Some(id) = self.tags.get(&tag).cloned() else {
            return false;
        };
        let Some(record) = self.requests.get(&id) else {
            return false;
        };
        if record.state != LocalState::Queued {
            return false;
        }
        self.settle_op(&id, Some(err_payload(reason)), SettleCause::Failed);
        true
    }

    pub(crate) fn effective_deadline(
        record: &LocalRequest,
        now: u64,
        owner_closed: &impl Fn(&str) -> bool,
    ) -> Option<u64> {
        if record.deadline.is_some() {
            return record.deadline.filter(|deadline| *deadline <= now);
        }
        let LocalOwner::Job { host, .. } = &record.owner else {
            return None;
        };
        (Self::is_wire_child(record) && owner_closed(host)).then_some(0)
    }

    pub(crate) fn is_wire_child(record: &LocalRequest) -> bool {
        matches!(record.route, LocalRoute::Wire { .. })
            && matches!(record.owner, LocalOwner::Job { .. })
    }

    pub(crate) fn wire_child_of(record: &LocalRequest, host: &str) -> bool {
        Self::is_wire_child(record)
            && matches!(&record.owner, LocalOwner::Job { host: h, .. } if h == host)
    }

    pub(crate) fn settle_child_wire(
        &mut self,
        host: &str,
        envelope: &Envelope,
    ) -> Result<Option<LocalCompletion>> {
        let Some(record) = self.wire_identity(envelope) else {
            return Ok(None);
        };
        if !Self::wire_child_of(record, host) {
            return Ok(None);
        }
        if envelope.payload == Value::Null {
            return Err(EbaError::UnreadableResult("result body is null".into()));
        }
        let id = record.id.clone();
        let taken = self.take_wire(&id, Some(envelope.payload.clone()), SettleCause::Reply);
        Ok(taken)
    }

    pub fn buried_wire(&mut self, host: &str, envelope: &Envelope) -> Option<LocalCompletion> {
        if envelope.payload == Value::Null {
            return None;
        }
        let record = self.wire_identity(envelope)?;
        if !Self::wire_child_of(record, host) {
            return None;
        }
        let id = record.id.clone();
        self.take_wire(
            &id,
            Some(err_payload("delivery_failed")),
            SettleCause::Failed,
        )
    }

    pub(crate) fn take_wire(
        &mut self,
        id: &EnvelopeId,
        body: Option<Value>,
        cause: SettleCause,
    ) -> Option<LocalCompletion> {
        let record = self.forget(id, false)?;
        let LocalOwner::Job { host, job, stage } = &record.owner else {
            return None;
        };
        if let Some(trace) = self.trace.as_ref() {
            trace.record(|| TraceEvent::RequestSettled {
                id: record.id.clone(),
                reason: cause.reason(body.as_ref()),
            });
        }
        Some(LocalCompletion {
            host: host.clone(),
            job: job.clone(),
            stage: stage.clone(),
            completion: Completion {
                request_id: record.id,
                body,
            },
        })
    }

    pub(crate) fn is_unobserved(record: &LocalRequest) -> bool {
        matches!(record.route, LocalRoute::Managed { .. })
            && record.claimer.is_none()
            && matches!(
                &record.owner,
                LocalOwner::Front { slot, pay: None } if slot.is_unique()
            )
    }

    pub(crate) fn deadline_and_unobserved(&self) -> (Option<u64>, bool) {
        let mut deadline = None;
        let mut unobserved = false;
        for record in self.requests.values() {
            if let Some(at) = record.deadline {
                deadline = Some(deadline.map_or(at, |d: u64| d.min(at)));
            }
            if Self::is_unobserved(record) {
                unobserved = true;
            }
        }
        (deadline, unobserved)
    }

    pub fn cancel_owner(&mut self, host: &str, job: &EnvelopeId) {
        if self
            .owned
            .get(host)
            .is_some_and(|jobs| jobs.contains_key(job))
        {
            self.cancel_children(vec![(host.into(), job.clone())]);
        }
    }

    pub fn close_target(&mut self, target: &str, reason: &str) {
        let ids: Vec<EnvelopeId> = self
            .requests
            .iter()
            .filter(|(_, record)| record.actor() == Some(target))
            .map(|(id, _)| id.clone())
            .collect();
        self.cancel_roots(ids, Some(err_payload(reason)), SettleCause::HostClosing);
    }
}
