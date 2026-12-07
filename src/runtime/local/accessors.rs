use super::*;

impl LocalBook {
    pub fn reject_job(
        &mut self,
        intent: &Intent,
        host: &str,
        job: &EnvelopeId,
        error: &EbaError,
    ) -> bool {
        let label = if error.is_backpressure() {
            "backpressure"
        } else if error.is_ambiguous_route() {
            "ambiguous_route"
        } else if matches!(error, EbaError::EnvelopeBuild(_)) {
            "invalid_request"
        } else if matches!(error, EbaError::Other(_)) {
            "schema_rejected"
        } else if matches!(error, EbaError::Delivery(_)) {
            "route_changed"
        } else {
            return false;
        };
        self.push_pending(LocalCompletion {
            host: host.to_string(),
            job: job.clone(),
            stage: intent.stage.clone(),
            completion: Completion {
                request_id: intent.request.header.id.clone(),
                body: Some(err_payload(label)),
            },
        });
        true
    }

    pub(crate) fn push_pending(&mut self, item: LocalCompletion) {
        let key = self.next_pending_key;
        self.next_pending_key = key.checked_add(1).expect("completion keys exhausted");
        let scope = self.scope_mut(&item.host, &item.job);
        let owner = scope
            .completions
            .is_empty()
            .then(|| (item.host.clone(), item.job.clone()));
        scope.completions.push_back((key, item));
        if let Some(owner) = owner {
            self.readiness.insert(key, owner);
        }
    }

    pub fn ready_owner_count(&self) -> usize {
        self.readiness.len()
    }

    pub fn completion_cutoff(&self) -> Option<u64> {
        (!self.readiness.is_empty()).then(|| self.next_pending_key - 1)
    }

    pub fn take_pending(&mut self, last: u64) -> Option<LocalCompletion> {
        let (&key, _) = self.readiness.first_key_value()?;
        if key > last {
            return None;
        }
        let (_, (host, job)) = self.readiness.pop_first()?;
        let scope = self
            .owned
            .get_mut(&host)
            .and_then(|jobs| jobs.get_mut(&job))
            .expect("ready job has no owner scope");
        let (seq, item) = scope
            .completions
            .pop_front()
            .expect("ready job has no completion");
        debug_assert_eq!(seq, key);

        if let Some((head, _)) = scope.completions.front() {
            self.readiness.insert(*head, (host, job));
        } else {
            self.prune_scope(&host, &job);
        }
        Some(item)
    }

    pub fn count_owner(&self, host: &str, job: &EnvelopeId) -> usize {
        self.owned
            .get(host)
            .and_then(|jobs| jobs.get(job))
            .map_or(0, |scope| scope.requests.len() + scope.completions.len())
    }

    pub fn size(&self) -> usize {
        self.requests.len()
    }

    pub fn wire_count(&self) -> usize {
        self.requests
            .values()
            .filter(|record| {
                matches!(record.route, LocalRoute::Wire { .. })
                    && matches!(record.owner, LocalOwner::Front { .. })
            })
            .count()
    }

    pub fn owner_wire_count(&self, host: &str) -> usize {
        self.owned
            .get(host)
            .map(|jobs| {
                jobs.values()
                    .flat_map(|scope| scope.requests.iter())
                    .filter(|id| self.requests.get(*id).is_some_and(Self::is_wire_child))
                    .count()
            })
            .unwrap_or(0)
    }

    pub fn counts_for(&self, actor: &str) -> (usize, usize) {
        let mut queued = 0;
        let mut running = 0;
        for record in self.requests.values() {
            if record.actor() != Some(actor) {
                continue;
            }
            match record.state {
                LocalState::Queued => queued += 1,
                LocalState::Running => running += 1,
            }
        }
        (queued, running)
    }

    pub fn counts(&self) -> (usize, usize) {
        let mut queued = 0;
        let mut running = 0;
        for record in self.requests.values() {
            match record.state {
                LocalState::Queued => queued += 1,
                LocalState::Running => running += 1,
            }
        }
        (queued, running)
    }
}
