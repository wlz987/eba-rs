use super::{Core, HostState};
use crate::envelope::{Envelope, EnvelopeId};
use crate::errors::Result;
use crate::job::effect::Effect;
use crate::job::job::Lifecycle;
use crate::mail::{Bus, RequestDelivery};
use crate::prelude::*;
use crate::trace::TraceEvent;
use crate::value::err_payload;

impl Core {
    pub fn revoke(&mut self, request_ids: &[EnvelopeId], bus: &Bus, pinned: u64) -> bool {
        self.revoke_with(request_ids, bus, pinned, "cancelled")
    }
    fn revoke_with(
        &mut self,
        request_ids: &[EnvelopeId],
        bus: &Bus,
        pinned: u64,
        reason: &str,
    ) -> bool {
        let mut progressed = false;
        if !request_ids.is_empty() {
            let before = self.queue.len();
            self.queue.retain(|e| !request_ids.contains(&e.header.id));
            progressed |= self.queue.len() != before;
            for id in request_ids {
                progressed |= self.sub.remove_by_id(id);
            }
        }
        self.revoke_jobs(request_ids, bus, pinned, reason) || progressed
    }

    pub(crate) fn revoke_delivery(
        &mut self,
        delivery: &RequestDelivery,
        bus: &Bus,
        pinned: u64,
    ) -> bool {
        if !self.sub.same_inbox(&delivery.inbox) {
            return false;
        }
        let queued = self.queue.len();
        self.queue
            .retain(|envelope| !envelope.matches_delivery(&delivery.tag));
        let mut progressed = self.queue.len() != queued;
        progressed |= self.sub.remove_delivery(&delivery.tag);
        let matches_job = self
            .jobs
            .get(&delivery.id)
            .is_some_and(|job| job.state.root.matches_delivery(&delivery.tag));
        if matches_job {
            progressed |= self.revoke_jobs(
                core::slice::from_ref(&delivery.id),
                bus,
                pinned,
                "cancelled",
            );
        }
        progressed
    }

    fn revoke_jobs(
        &mut self,
        request_ids: &[EnvelopeId],
        bus: &Bus,
        pinned: u64,
        reason: &str,
    ) -> bool {
        let mut progressed = false;
        for id in request_ids {
            if let Some(lease) = self.held.get(id) {
                if !lease.is_closed() && lease.peek().is_none() {
                    let _ = lease.revoke(reason);
                    progressed = true;
                }
            }
        }
        for id in request_ids {
            let cancellable = self
                .jobs
                .get(id)
                .map(|job| job.state.lifecycle == Lifecycle::Active && !job.state.held);
            match cancellable {
                None => {
                    self.cancel_pending.remove(id);
                }
                Some(false) => {
                    self.cancel_pending.remove(id);
                }
                Some(true) => {
                    self.local_settle(id, Some(err_payload(reason)));
                    self.local_cancel_owner(id);
                    let effects = {
                        let job = self.jobs.get_mut(id).expect("cancellable job");
                        match job.state.notified {
                            true => Vec::new(),
                            false => {
                                job.state.notified = true;
                                match job.hooks.try_on_finished(Some(err_payload(reason))) {
                                    Ok(e) => e,
                                    Err(_) => {
                                        job.state.transition(Lifecycle::Finished);
                                        vec![Effect::Finish {
                                            body: err_payload("job_failed"),
                                        }]
                                    }
                                }
                            }
                        }
                    };
                    self.leases.cancel(id);
                    self.apply_finished_effects(id, effects, bus, pinned);
                    self.remove_job(id);
                    progressed = true;
                }
            }
        }
        progressed
    }
    pub fn has_cancellations(&self) -> bool {
        self.leases.has_cancelled() || !self.cancel_pending.is_empty()
    }
    pub fn take_pending_cancels(&mut self) -> Vec<EnvelopeId> {
        if self.cancel_pending.is_empty() {
            return Vec::new();
        }
        core::mem::take(&mut self.cancel_pending)
            .into_iter()
            .collect()
    }
    pub fn close_and_collect(&mut self, bus: &Bus, pinned: u64) -> Result<Vec<Envelope>> {
        self.close_and_collect_with(bus, pinned, "host_draining")
    }
    pub fn close_and_collect_with(
        &mut self,
        bus: &Bus,
        pinned: u64,
        reason: &str,
    ) -> Result<Vec<Envelope>> {
        if self.state == HostState::Closed {
            return Ok(core::mem::take(&mut self.abandoned));
        }
        if self.state != HostState::Closing {
            let retired = self.retire_once(bus, pinned, reason);
            self.abandoned.extend(retired);
        }
        self.leases.recover();
        if self.leases.unreleased() > 0 || self.leases.size() > 0 {
            return Err(crate::errors::EbaError::LeasePending(
                "lease release pending at close".into(),
            ));
        }
        let mut terminal_error: Option<crate::errors::EbaError> = None;
        match self.records.settle() {
            Ok(_) => {}
            Err(error) if self.records.terminal_flush_error().is_some() => {
                terminal_error = Some(error);
            }
            Err(error) => return Err(error),
        }
        self.state = HostState::Closed;
        match terminal_error {
            Some(error) => Err(error),
            None => Ok(core::mem::take(&mut self.abandoned)),
        }
    }
    fn retire_once(&mut self, bus: &Bus, pinned: u64, reason: &str) -> Vec<Envelope> {
        let mut abandoned = Vec::new();
        let ids: Vec<EnvelopeId> = self.jobs.keys().cloned().collect();
        let actor = self.actor_id.clone();
        self.local_close_target(&actor, reason);
        for id in &ids {
            self.local_settle(id, Some(err_payload(reason)));
            self.local_cancel_owner(id);
        }
        for id in &ids {
            if let Some(job) = self.jobs.get_mut(id) {
                if !job.state.notice {
                    job.state.notice = true;
                    let root = job.state.root.clone();
                    self.abandoned.push(root.clone());
                    if !job.state.notified {
                        job.hooks.on_rejected(&root, reason);
                    }
                }
            }
        }
        for lease in self.held.values() {
            if !lease.is_closed() {
                if lease.peek().is_none() {
                    let _ = lease.revoke("host_closing");
                }
                lease.close();
            }
        }
        self.held.clear();
        for job in self.jobs.values_mut() {
            job.state.held = false;
        }
        if !ids.is_empty() {
            self.revoke_with(&ids, bus, pinned, reason);
        }
        abandoned.append(&mut self.mailbox.drain());
        abandoned.extend(core::mem::take(&mut self.queue));
        abandoned.extend(self.sub.retire());
        bus.unsubscribe_inbox(&self.sub);
        self.continuations.clear();
        self.cancel_pending.clear();
        self.signal.clear(
            crate::notify::READ
                | crate::notify::TIMER
                | crate::notify::WORK
                | crate::notify::DELIVERY,
        );
        self.state = HostState::Closing;
        abandoned
    }
    pub(super) fn remove_job(&mut self, id: &EnvelopeId) {
        if let Some(job) = self.jobs.get_mut(id) {
            if job.state.lifecycle == Lifecycle::Active {
                job.state.transition(Lifecycle::Delivering);
            }
            if job.state.lifecycle == Lifecycle::Delivering {
                job.state.transition(Lifecycle::Finished);
            }
        }
        if self
            .jobs
            .get(id)
            .is_some_and(|job| job.state.local.is_some())
        {
            self.local_settle(id, Some(err_payload("cancelled")));
        }
        self.local_cancel_owner(id);
        if let Some(lease) = self.held.remove(id) {
            let _ = lease.revoke("cancelled");
            lease.close();
        }
        self.leases.cancel(id);
        self.continuations.retain(|_, wait| &wait.owner != id);
        self.cancel_pending.remove(id);
        if self.jobs.remove(id).is_some() {
            if let Some(trace) = self.trace() {
                let actor = self.actor_id.clone();
                let job = id.clone();
                trace.record(|| TraceEvent::JobExited { actor, job });
            }
        }
    }
    pub fn pending_cancels_len(&self) -> usize {
        self.cancel_pending.len()
    }
    pub fn mailbox_len(&self) -> usize {
        self.mailbox.len()
    }
}
