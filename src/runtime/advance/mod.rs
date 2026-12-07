use super::dirty::Change;
use super::local::WireMatch;
use super::{
    sync_core_id, sync_core_parts, CloseReport, DurabilityGap, PendingClose, Runtime, Scope,
};
use crate::envelope::{make_envelope, Address, MakeEnvelope};
use crate::errors::{EbaError, Result};
use crate::job::core::{Core, HostState};
use crate::job::DEFAULT_ACTIVE_LIMIT;
use crate::mail::{Bus, RequestDelivery};
use crate::prelude::*;
use crate::time::saturating_now;
use crate::value::err_payload;

impl Runtime {
    pub(super) fn flush_dispatch_from(&mut self, from: usize) {
        loop {
            let taken = self.local.borrow_mut().take_dispatch_at(from);
            let Some(dispatch) = taken else {
                break;
            };
            dispatch.run();
        }
    }

    fn resume_local_completions(&mut self, pinned: u64) -> bool {
        let Some(last) = self.local.borrow().completion_cutoff() else {
            return false;
        };
        let mut progressed = false;
        loop {
            let item = self.local.borrow_mut().take_pending(last);
            let Some(item) = item else { break };
            if let Some(core) = self.hosts.get_mut(&item.host) {
                if core.resume_stage(&item.job, &item.stage, item.completion, &self.bus, pinned) {
                    sync_core_parts(&mut self.agenda, &item.host, core);
                    progressed = true;
                }
            }
        }
        progressed
    }

    pub(super) fn drain_local_cancels(&mut self, pinned: u64) -> bool {
        let count = self.local.borrow().cancels_owed();
        let mut progressed = false;
        for _ in 0..count {
            let next = self.local.borrow_mut().take_cancel();
            let Some(receipt) = next else {
                break;
            };
            progressed |= self.revoke_delivery(receipt, pinned);
        }
        progressed
    }

    fn expire_local(&mut self, pinned: u64) -> bool {
        let hosts = &self.hosts;
        let expired = self.local.borrow_mut().expire(pinned, |owner| {
            hosts.get(owner).is_some_and(|c| c.sub.is_closed())
        });
        self.drain_local_cancels(pinned) || expired
    }

    fn visit_active(
        &mut self,
        mut visit: impl FnMut(&mut Core, &Bus) -> Result<bool>,
    ) -> Result<bool> {
        let mut cursor = None;
        let mut progress = false;
        while let Some((id, actor)) = self.agenda.next_active_after(cursor) {
            cursor = Some(id);
            if let Some(core) = self.hosts.get_mut(actor) {
                let moved = visit(core, &self.bus)?;
                if moved || !core.has_work() {
                    sync_core_id(&mut self.agenda, id, core);
                }
                progress |= moved;
            }
        }
        Ok(progress)
    }

    fn apply_signal_events(&mut self) {
        while let Some((id, change)) = self.dirty.borrow_mut().take_next() {
            match change {
                Change::Wake { requeue } => {
                    if requeue {
                        self.agenda.unqueue_id(id);
                    }
                    self.agenda.enqueue_id(id);
                }
                Change::Clear { seen_wake } => {
                    if seen_wake {
                        self.agenda.enqueue_id(id);
                    }
                    self.agenda.unqueue_id(id);
                }
                Change::Unbind => self.agenda.unbind_signal_id(id),
            }
        }
    }

    pub fn advance(&mut self) -> Result<bool> {
        if self.state == HostState::Closed {
            return Err(EbaError::Reentrant("closed runtime".into()));
        }
        if self.claim.is_none() {
            return Err(EbaError::Reentrant("runtime no longer owns the bus".into()));
        }
        if self.closing_here() {
            return Err(EbaError::Reentrant("closing runtime".into()));
        }
        self.flush_dispatch_from(0);
        let (result, surfaced) = self.advance_turn();
        self.flush_dispatch_from(0);
        if let Some(id) = surfaced {
            self.take_pending_error(Scope::Generation(id));
        }
        result
    }

    fn advance_turn(&mut self) -> (Result<bool>, Option<u64>) {
        let mut surfaced = None;
        let result = self.advance_phases(&mut surfaced);
        (result, surfaced)
    }

    fn advance_phases(&mut self, surfaced: &mut Option<u64>) -> Result<bool> {
        self.bus.flush_pending_deliveries();
        self.apply_signal_events();
        if let Some(message) = self.agenda.take_fault() {
            return Err(EbaError::Wake(message));
        }
        let pinned = saturating_now(self.clock.as_ref());
        let delta = self
            .last_now_ms
            .map(|last| pinned.saturating_sub(last))
            .unwrap_or(0);
        self.last_now_ms = Some(pinned);
        let mut progressed = false;
        if self.expire_local(pinned) {
            progressed = true;
        }
        if self.resume_local_completions(pinned) {
            progressed = true;
        }
        progressed |= self.visit_active(|core, _| {
            core.charge_leases(delta);
            core.expire_held(pinned);
            core.settle_records()
        })?;
        progressed |= self.visit_active(|core, bus| Ok(core.resume_record_waits(bus, pinned)))?;
        self.agenda.due(pinned);
        progressed |= self.visit_active(|core, bus| Ok(core.expire_and_resume(bus, pinned)))?;
        if self.drain_local_cancels(pinned) {
            progressed = true;
        }
        self.apply_signal_events();
        progressed |=
            self.visit_active(|core, bus| Ok(core.wants_pump() && core.pump(bus, pinned)))?;
        if self.drain_local_cancels(pinned) {
            progressed = true;
        }
        self.visit_active(|core, _| {
            if let Some(error) = core.pending_error.take() {
                return Err(error);
            }
            Ok(false)
        })?;
        progressed |= self.visit_active(|core, bus| {
            Ok(!core.held.is_empty() && core.resolve_held(bus, pinned))
        })?;
        if self.drain_local_cancels(pinned) {
            progressed = true;
        }
        if self.settle_all_buried(pinned)? {
            progressed = true;
        }
        if self.read_front_replies() {
            progressed = true;
        }
        if self.drain_local_cancels(pinned) {
            progressed = true;
        }
        let mut closing = Vec::new();
        self.visit_active(|core, _| {
            if core.close_requested {
                closing.push(core.actor_id.clone());
            }
            Ok(false)
        })?;
        for actor in closing {
            let host_id = self.hosts.get(&actor).expect("closing host").host_id;
            let mut gap = None;
            let retired = self.retire_host(&actor, pinned, &mut gap);
            self.drain_local_cancels(pinned);
            match retired {
                Ok(None) => progressed = true,
                Ok(Some(error)) => {
                    *surfaced = Some(host_id);
                    return Err(error);
                }
                Err(error) => return Err(error),
            }
        }
        Ok(progressed)
    }

    fn read_front_replies(&mut self) -> bool {
        let mut progressed = false;
        for _ in 0..DEFAULT_ACTIVE_LIMIT {
            if self.orphans_full() {
                break;
            }
            let Some(reply) = self.front.try_recv() else {
                break;
            };
            progressed = true;
            if self.local.borrow_mut().settle_wire(&reply) == WireMatch::Unreadable {
                self.abandoned.push(reply);
            }
        }
        progressed
    }

    fn revoke_delivery(&mut self, receipt: RequestDelivery, pinned: u64) -> bool {
        let owner = self.local.borrow().actor_for_inbox(&receipt.inbox);
        let Some(owner) = owner else {
            return receipt.inbox.remove_delivery(&receipt.tag);
        };
        let Some(core) = self.hosts.get_mut(&owner) else {
            return false;
        };
        let progressed = core.revoke_delivery(&receipt, &self.bus, pinned);
        if progressed {
            sync_core_parts(&mut self.agenda, &owner, core);
        }
        progressed
    }

    fn settle_all_buried(&mut self, pinned: u64) -> Result<bool> {
        let mut unhandled = Vec::new();
        let progressed = self.visit_active(|core, bus| {
            let (moved, letters) = core.settle_buried(bus, pinned);
            unhandled.extend(letters);
            Ok(moved)
        })?;
        let mut refused: Option<EbaError> = None;
        for letter in unhandled {
            let correlation = letter.correlation_id().cloned().unwrap_or_default();
            let failure = make_envelope(MakeEnvelope {
                topic: letter.header.topic.clone(),
                payload: err_payload("delivery_failed"),
                from: letter.header.from.clone(),
                id_gen: self.id_gen.as_ref(),
                address: Address::Result {
                    correlation_id: correlation.clone(),
                },
                cause: letter.header.cause.clone(),
                sv: 1,
            })
            .expect("delivery_failed envelope");
            if let Err(error) = self.bus.deliver(&failure, 0) {
                refused.get_or_insert_with(|| {
                    let text = format!("delivery_failed for {correlation} refused: {error}");
                    match error {
                        EbaError::Backpressure(_) => EbaError::Backpressure(text),
                        _ => EbaError::Delivery(text),
                    }
                });
            }
        }
        if let Some(error) = refused {
            return Err(error);
        }
        Ok(progressed)
    }
    pub(super) fn retire_host(
        &mut self,
        actor: &str,
        pinned: u64,
        gaps: &mut Option<DurabilityGap>,
    ) -> Result<Option<EbaError>> {
        let core = self.hosts.get_mut(actor).expect("closing host");
        let result = core.close_and_collect(&self.bus, pinned);
        let terminal_error = match result {
            Ok(roots) => {
                core.abandoned.extend(roots);
                None
            }
            Err(error) if core.state == HostState::Closed => Some(error),
            Err(error) => {
                let recorded = core.records.last_seq();
                let durable = core.records.durable();
                if recorded > durable {
                    *gaps = Some(DurabilityGap {
                        actor: actor.to_string(),
                        recorded,
                        durable,
                        terminal_error: core.records.terminal_flush_error().cloned(),
                    });
                }
                return Err(error);
            }
        };
        let terminal_error = core
            .records
            .terminal_flush_error()
            .cloned()
            .or(terminal_error);
        let recorded = core.records.last_seq();
        let durable = core.records.durable();
        if recorded > durable {
            *gaps = Some(DurabilityGap {
                actor: actor.to_string(),
                recorded,
                durable,
                terminal_error: terminal_error.clone(),
            });
        }
        let settled = core::mem::take(&mut core.abandoned);
        let report = CloseReport {
            abandoned: settled,
            durability_gaps: gaps.take().into_iter().collect(),
            error: terminal_error.clone(),
        };
        if !report.is_empty() {
            self.pending_close.push_back(PendingClose {
                host_id: core.host_id,
                actor: actor.to_string(),
                report,
            });
        }
        self.local.borrow_mut().unregister_host(&core.sub);
        let retired = self.hosts.remove(actor);
        let id = self.agenda.id_of(actor);
        self.agenda.remove(actor);
        if let Some(id) = id {
            self.dirty.borrow_mut().purge(id);
        }
        drop(retired);
        Ok(terminal_error)
    }
}
