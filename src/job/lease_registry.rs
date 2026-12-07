use crate::envelope::{Completion, Envelope, EnvelopeId};
use crate::errors::{EbaError, Result};
use crate::job::lease::Lease;
use crate::mail::RequestDelivery;
use crate::prelude::*;
use crate::time::Deadlines;
use crate::value::Value;
pub struct LeaseContinuation {
    pub owner: EnvelopeId,
    pub stage: String,
}
struct LeaseEntry {
    lease: Lease,
    continuation: LeaseContinuation,
    topic: String,
    cause: Option<EnvelopeId>,
    delivery: Option<RequestDelivery>,
}
pub struct LeaseRegistry {
    entries: BTreeMap<EnvelopeId, LeaseEntry>,
    deadlines: Deadlines<EnvelopeId>,
    owners: BTreeMap<EnvelopeId, BTreeSet<EnvelopeId>>,
    cancelled: Vec<EnvelopeId>,
    stuck: BTreeSet<EnvelopeId>,
}
impl LeaseRegistry {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            deadlines: Deadlines::new(),
            owners: BTreeMap::new(),
            cancelled: Vec::new(),
            stuck: BTreeSet::new(),
        }
    }
    pub fn size(&self) -> usize {
        self.entries.len()
    }
    pub fn next_deadline_ms(&self) -> Option<u64> {
        self.deadlines.next_ms()
    }
    pub fn holds(&self, request_id: &EnvelopeId) -> bool {
        self.entries.contains_key(request_id)
    }
    pub fn count(&self, owner: &EnvelopeId) -> usize {
        self.owners.get(owner).map(|s| s.len()).unwrap_or(0)
    }
    pub(crate) fn validate_new_id(&self, request_id: &EnvelopeId) -> Result<()> {
        if self.entries.contains_key(request_id) {
            return Err(EbaError::EnvelopeBuild(format!(
                "duplicate request id: {}",
                request_id
            )));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn submit(
        &mut self,
        request_id: EnvelopeId,
        lease: Lease,
        owner: EnvelopeId,
        stage: impl Into<String>,
        deadline_ms: Option<u64>,
        topic: impl Into<String>,
        cause: Option<EnvelopeId>,
    ) -> Result<()> {
        self.validate_new_id(&request_id)?;
        let continuation = LeaseContinuation {
            owner: owner.clone(),
            stage: stage.into(),
        };
        self.entries.insert(
            request_id.clone(),
            LeaseEntry {
                lease: lease.clone(),
                continuation,
                topic: topic.into(),
                cause,
                delivery: None,
            },
        );
        self.owners
            .entry(owner)
            .or_default()
            .insert(request_id.clone());
        if let Some(d) = deadline_ms {
            let _ = self.deadlines.add(request_id, d);
        }
        Ok(())
    }
    pub(crate) fn bind_delivery(&mut self, id: &EnvelopeId, delivery: Option<RequestDelivery>) {
        if let Some(entry) = self.entries.get_mut(id) {
            entry.delivery = delivery;
        }
    }

    pub fn take_result(
        &mut self,
        envelope: &Envelope,
    ) -> Result<Option<(EnvelopeId, String, Completion)>> {
        let Some(id) = envelope.correlation_id().cloned() else {
            return Ok(None);
        };
        if !self
            .entries
            .get(&id)
            .is_some_and(|e| e.topic == envelope.header.topic && e.cause == envelope.header.cause)
        {
            return Ok(None);
        }
        let body = {
            let Some(entry) = self.entries.get(&id) else {
                return Ok(None);
            };
            match entry.lease.take() {
                Some(body) => body,
                None if envelope.payload == Value::Null => {
                    return Err(EbaError::UnreadableResult("result body is null".into()));
                }
                None => envelope.payload.clone(),
            }
        };
        let Some(entry) = self.entries.remove(&id) else {
            return Ok(None);
        };
        self.deadlines.remove(&id);
        self.forget(&entry.continuation.owner, &id);
        let completion = Completion {
            request_id: id.clone(),
            body: Some(body),
        };
        Ok(Some((
            entry.continuation.owner,
            entry.continuation.stage,
            completion,
        )))
    }
    pub fn expire_due(&mut self, now_ms: u64) -> Option<(EnvelopeId, String, Completion)> {
        let id = self.deadlines.peek_due(now_ms)?;
        self.expire_at(&id)
    }

    pub(crate) fn due_in_order(&self, now_ms: u64) -> Vec<EnvelopeId> {
        self.deadlines.due_in_order(now_ms)
    }

    pub(crate) fn expire_at(
        &mut self,
        id: &EnvelopeId,
    ) -> Option<(EnvelopeId, String, Completion)> {
        self.deadlines.remove(id);
        let entry = self.entries.remove(id)?;
        self.forget(&entry.continuation.owner, id);
        self.record_cancel(id.clone(), entry.delivery);
        Some((
            entry.continuation.owner,
            entry.continuation.stage,
            Completion {
                request_id: id.clone(),
                body: None,
            },
        ))
    }

    pub fn has_cancelled(&self) -> bool {
        !self.cancelled.is_empty()
    }
    pub fn take_cancelled(&mut self) -> Vec<EnvelopeId> {
        core::mem::take(&mut self.cancelled)
    }

    fn record_cancel(&mut self, id: EnvelopeId, delivery: Option<RequestDelivery>) {
        if let Some(delivery) = delivery {
            delivery.inbox.remove_delivery(&delivery.tag);
        }
        self.cancelled.push(id);
    }
    pub fn take_by_id(&mut self, request_id: &EnvelopeId) -> Option<(EnvelopeId, String)> {
        let entry = self.entries.remove(request_id)?;
        self.deadlines.remove(request_id);
        self.forget(&entry.continuation.owner, request_id);
        Some((entry.continuation.owner, entry.continuation.stage))
    }
    pub fn cancel(&mut self, owner: &EnvelopeId) {
        if let Some(ids) = self.owners.remove(owner) {
            for id in ids {
                if let Some(entry) = self.entries.remove(&id) {
                    let _ = entry.lease.revoke("cancelled");
                    self.deadlines.remove(&id);
                    self.record_cancel(id, entry.delivery);
                }
            }
        }
    }
    pub fn cancel_cascade(&mut self, owner: &EnvelopeId) {
        let mut pending: Vec<EnvelopeId> = self
            .owners
            .remove(owner)
            .unwrap_or_default()
            .into_iter()
            .rev()
            .collect();
        while let Some(id) = pending.pop() {
            let Some(entry) = self.entries.remove(&id) else {
                continue;
            };
            let _ = entry.lease.revoke("cancelled");
            self.deadlines.remove(&id);
            if let Some(children) = self.owners.remove(&id) {
                pending.extend(children.into_iter().rev());
            }
            self.record_cancel(id, entry.delivery);
        }
    }
    pub fn remember_stuck(&mut self, id: EnvelopeId) {
        self.stuck.insert(id);
    }
    pub fn unreleased(&self) -> usize {
        self.stuck.len()
    }
    pub fn recover(&mut self) -> usize {
        let ids: Vec<EnvelopeId> = core::mem::take(&mut self.stuck).into_iter().collect();
        for id in &ids {
            let _ = self.take_by_id(id);
        }
        ids.len()
    }
    pub fn elapse_open(&mut self) -> usize {
        let ids: Vec<EnvelopeId> = self
            .entries
            .keys()
            .filter(|id| self.deadlines.at(id).is_none())
            .cloned()
            .collect();
        for id in &ids {
            let _ = self.deadlines.add(id.clone(), 0);
        }
        ids.len()
    }
    fn forget(&mut self, owner: &EnvelopeId, id: &EnvelopeId) {
        if let Some(set) = self.owners.get_mut(owner) {
            set.remove(id);
            if set.is_empty() {
                self.owners.remove(owner);
            }
        }
    }
}
impl Default for LeaseRegistry {
    fn default() -> Self {
        Self::new()
    }
}
