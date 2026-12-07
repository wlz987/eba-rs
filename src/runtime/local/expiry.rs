use super::*;

impl LocalBook {
    pub fn expire(&mut self, now: u64, owner_closed: impl Fn(&str) -> bool) -> bool {
        let mut due: Vec<(u64, u64, EnvelopeId)> = Vec::new();
        let mut unobserved: Vec<EnvelopeId> = Vec::new();
        for (id, record) in &self.requests {
            if let Some(deadline) = Self::effective_deadline(record, now, &owner_closed) {
                due.push((deadline, record.seq, id.clone()));
            } else if Self::is_unobserved(record) {
                unobserved.push(id.clone());
            }
        }
        let progressed = !due.is_empty() || !unobserved.is_empty();
        due.sort();
        self.cancel_roots(unobserved, None, SettleCause::Cancelled);
        let timed_out = due.into_iter().map(|(_, _, id)| id).collect();
        self.cancel_roots(timed_out, None, SettleCause::Reply);
        progressed
    }

    pub(crate) fn cancel_children(&mut self, mut owners: Vec<(String, EnvelopeId)>) {
        while let Some((host, job)) = owners.pop() {
            let Some(jobs) = self.owned.get_mut(&host) else {
                continue;
            };
            let Some(scope) = jobs.remove(&job) else {
                continue;
            };
            if jobs.is_empty() {
                self.owned.remove(&host);
            }
            if let Some((head, _)) = scope.completions.front() {
                self.readiness.remove(head);
            }
            for id in scope.requests {
                if let Some(record) = self.remove_for_cancel(&id) {
                    if let Some(trace) = self.trace.as_ref() {
                        trace.record(|| TraceEvent::RequestSettled {
                            id: record.id.clone(),
                            reason: SettleReason::Cancelled,
                        });
                    }
                    if let Some(claimer) = &record.claimer {
                        if let Some(actor) = record.actor() {
                            owners.push((actor.into(), claimer.clone()));
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn cancel_roots(
        &mut self,
        ids: Vec<EnvelopeId>,
        body: Option<Value>,
        cause: SettleCause,
    ) {
        let mut owners: Vec<(String, EnvelopeId)> = Vec::new();
        let mut detached_roots: Vec<LocalRequest> = Vec::new();

        for id in &ids {
            if let Some(record) = self.remove_for_cancel(id) {
                if let Some(claimer) = &record.claimer {
                    if let Some(actor) = record.actor() {
                        owners.push((actor.into(), claimer.clone()));
                    }
                }
                detached_roots.push(record);
            }
        }

        self.cancel_children(owners);

        for record in detached_roots {
            self.deliver(record, body.clone(), cause);
        }
    }

    pub(crate) fn settle_op(&mut self, id: &EnvelopeId, body: Option<Value>, cause: SettleCause) {
        if let Some(record) = self.forget(id, true) {
            self.deliver(record, body, cause);
        }
    }

    pub(crate) fn deliver(
        &mut self,
        record: LocalRequest,
        body: Option<Value>,
        cause: SettleCause,
    ) {
        if let Some(trace) = self.trace.as_ref() {
            let reason = cause.reason(body.as_ref());
            trace.record(|| TraceEvent::RequestSettled {
                id: record.id.clone(),
                reason,
            });
        }
        let id = record.id;
        match record.owner {
            LocalOwner::Front { slot, pay } => {
                if pay.is_none() && slot.is_unique() {
                    return;
                }
                let completion = Completion {
                    request_id: id,
                    body,
                };
                if let Some(pay) = pay {
                    slot.settle(completion.clone());
                    self.dispatch.push_back(LocalDispatch { completion, pay });
                } else {
                    slot.settle(completion);
                }
            }
            LocalOwner::Job { host, job, stage } => {
                self.push_pending(LocalCompletion {
                    host,
                    job,
                    stage,
                    completion: Completion {
                        request_id: id,
                        body,
                    },
                });
            }
        }
    }
}
