use super::*;

impl LocalBook {
    pub fn close_all(&mut self, reason: &str) {
        self.drain_all(Self::close_front, reason);
    }

    pub(crate) fn discard_all(&mut self, reason: &str) {
        self.drain_all(Self::settle_front_quietly, reason);
    }

    pub(crate) fn drain_all(
        &mut self,
        settle: impl Fn(&mut Self, LocalRequest, &str),
        reason: &str,
    ) {
        let ids: Vec<EnvelopeId> = self.requests.keys().cloned().collect();
        let mut fronts: Vec<LocalRequest> = Vec::new();
        for id in ids {
            let Some(record) = self.remove_for_cancel(&id) else {
                continue;
            };
            if matches!(record.owner, LocalOwner::Front { .. }) {
                fronts.push(record);
            } else if let Some(trace) = self.trace.as_ref() {
                trace.record(|| TraceEvent::RequestSettled {
                    id: record.id.clone(),
                    reason: SettleReason::Closed,
                });
            }
        }
        for record in fronts {
            settle(self, record, reason);
        }
        self.readiness.clear();
        self.owned.clear();
    }

    pub(crate) fn close_front(&mut self, record: LocalRequest, reason: &str) {
        self.deliver(record, Some(err_payload(reason)), SettleCause::Closed);
    }

    pub(crate) fn settle_front_quietly(&mut self, record: LocalRequest, reason: &str) {
        let LocalOwner::Front { slot, pay } = record.owner else {
            return;
        };
        let completion = Completion {
            request_id: record.id,
            body: Some(err_payload(reason)),
        };
        slot.settle(completion.clone());
        if let Some(pay) = pay {
            self.dispatch.push_back(LocalDispatch { completion, pay });
        }
    }

    pub(crate) fn remember_owner(&mut self, record: &LocalRequest) {
        if let LocalOwner::Job { host, job, .. } = &record.owner {
            self.owned
                .entry(host.clone())
                .or_default()
                .entry(job.clone())
                .or_default()
                .requests
                .insert(record.id.clone());
        }
    }

    pub(crate) fn scope_mut(&mut self, host: &str, job: &EnvelopeId) -> &mut OwnerScope {
        self.owned
            .entry(host.into())
            .or_default()
            .entry(job.clone())
            .or_default()
    }

    pub(crate) fn prune_scope(&mut self, host: &str, job: &EnvelopeId) {
        if let Some(jobs) = self.owned.get_mut(host) {
            if jobs
                .get(job)
                .is_some_and(|scope| scope.requests.is_empty() && scope.completions.is_empty())
            {
                jobs.remove(job);
            }
            if jobs.is_empty() {
                self.owned.remove(host);
            }
        }
    }

    pub(crate) fn forget(&mut self, id: &EnvelopeId, keep_scope: bool) -> Option<LocalRequest> {
        let record = self.requests.remove(id)?;
        if let LocalRoute::Managed { tag, .. } = &record.route {
            self.tags.remove(tag);
        }
        if let LocalOwner::Job { host, job, .. } = &record.owner {
            if let Some(jobs) = self.owned.get_mut(host) {
                if let Some(scope) = jobs.get_mut(job) {
                    scope.requests.remove(id);
                }
            }
            if !keep_scope {
                self.prune_scope(host, job);
            }
        }
        Some(record)
    }

    pub(crate) fn remove_for_cancel(&mut self, id: &EnvelopeId) -> Option<LocalRequest> {
        let record = self.forget(id, false)?;
        let delivery = match &record.route {
            LocalRoute::Managed { inbox, tag, .. } => Some(RequestDelivery {
                inbox: inbox.clone(),
                id: record.id.clone(),
                tag: DeliveryTag::Local(*tag),
            }),
            LocalRoute::Wire { receipt, .. } => receipt.clone(),
        };
        if let Some(delivery) = delivery {
            self.cancels.push_back(delivery);
        }
        Some(record)
    }

    pub fn take_cancels(&mut self) -> VecDeque<RequestDelivery> {
        core::mem::take(&mut self.cancels)
    }

    pub(crate) fn take_cancel(&mut self) -> Option<RequestDelivery> {
        self.cancels.pop_front()
    }

    pub(crate) fn dispatch_cutoff(&self) -> usize {
        self.dispatch.len()
    }

    pub(crate) fn take_dispatch_at(&mut self, index: usize) -> Option<LocalDispatch> {
        self.dispatch.remove(index)
    }

    pub(crate) fn has_work(&self) -> bool {
        !self.dispatch.is_empty() || !self.cancels.is_empty() || self.retired_ows_outcome()
    }

    pub(crate) fn retired_ows_outcome(&self) -> bool {
        self.requests.values().any(|record| {
            let LocalRoute::Managed { inbox, .. } = &record.route else {
                return false;
            };
            inbox.is_closed()
                && match &record.owner {
                    LocalOwner::Front { slot, pay } => pay.is_none() && slot.is_ready(),
                    LocalOwner::Job { host, .. } => !self.owned.contains_key(host),
                }
        })
    }

    pub(crate) fn cancels_owed(&self) -> usize {
        self.cancels.len()
    }
}
