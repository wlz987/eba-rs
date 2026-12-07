use super::{run_hook, Core};
use crate::envelope::{Completion, Envelope, EnvelopeId};
use crate::errors::Result;
use crate::mail::Bus;
use crate::prelude::*;
use crate::value::err_payload;

impl Core {
    pub(crate) fn resume_stage(
        &mut self,
        job_id: &EnvelopeId,
        stage: &str,
        completion: Completion,
        bus: &Bus,
        pinned: u64,
    ) -> bool {
        let Some(job) = self.jobs.get_mut(job_id) else {
            return false;
        };
        let reply_to = self.reply_to.clone();
        let decision = run_hook(
            job,
            self.actor_id.clone(),
            reply_to,
            self.id_gen.as_ref(),
            |hooks, ctx| {
                let returned = hooks.try_on_stage_result(ctx, stage, completion)?;
                Ok(ctx.collect(returned))
            },
        );
        self.commit_hook(job_id, decision, bus, pinned);
        true
    }

    pub fn expire_and_resume(&mut self, bus: &Bus, pinned: u64) -> bool {
        let now = self.live_now(pinned);
        let due = self.leases.due_in_order(now);
        let mut progressed = false;
        for id in due {
            let Some((owner, stage, completion)) = self.leases.expire_at(&id) else {
                continue;
            };
            progressed = true;
            self.resume_stage(&owner, &stage, completion, bus, pinned);
        }
        progressed
    }
    pub fn settle_buried(&mut self, bus: &Bus, pinned: u64) -> (bool, Vec<Envelope>) {
        let buried = core::mem::take(&mut self.buried);
        let mut progressed = false;
        let mut unhandled = Vec::new();
        for letter in buried {
            if letter.header.address.kind() != "result" {
                continue;
            }
            let Some(request_id) = letter.correlation_id().cloned() else {
                continue;
            };
            if letter.payload != crate::value::Value::Null
                && self.local_settle_buried_wire(&letter, bus, pinned)
            {
                progressed = true;
                continue;
            }
            let Some((owner, stage)) = self.leases.take_by_id(&request_id) else {
                unhandled.push(letter);
                progressed = true;
                continue;
            };
            progressed = true;
            let completion = Completion {
                request_id: request_id.clone(),
                body: Some(err_payload("delivery_failed")),
            };
            self.resume_stage(&owner, &stage, completion, bus, pinned);
        }
        (progressed, unhandled)
    }
    pub fn take_cancelled(&mut self) -> Vec<EnvelopeId> {
        self.leases.take_cancelled()
    }
    pub fn charge_leases(&mut self, delta: u64) {
        for lease in self.held.values() {
            if lease.is_closed() || lease.is_settled() {
                continue;
            }
            if !lease.consume(delta) {
                let _ = lease.revoke("budget");
            }
        }
    }
    pub fn expire_held(&mut self, pinned: u64) {
        let now = self.live_now(pinned);
        for lease in self.held.values() {
            if lease.is_closed() {
                continue;
            }
            if lease.expired(now) {
                let _ = lease.revoke("deadline");
            }
        }
    }
    pub(super) fn resume(&mut self, bus: &Bus, result: &Envelope, pinned: u64) {
        match self.leases.take_result(result) {
            Ok(Some((owner, stage, completion))) => {
                self.resume_stage(&owner, &stage, completion, bus, pinned);
            }
            Ok(None) => {}
            Err(e) => self.abandon_result(result, e),
        }
    }
    pub fn resolve_held(&mut self, bus: &Bus, pinned: u64) -> bool {
        let ready: Vec<EnvelopeId> = self
            .held
            .iter()
            .filter(|(_, l)| l.peek().is_some())
            .map(|(id, _)| id.clone())
            .collect();
        let mut progressed = false;
        for id in ready {
            let Some(lease) = self.held.remove(&id) else {
                continue;
            };
            let body = lease.take();
            lease.close();
            let Some(job) = self.jobs.get_mut(&id) else {
                continue;
            };
            let reply = body.clone().unwrap_or_else(|| err_payload("no body"));
            job.state.held = false;
            job.state.replied = true;
            job.state.reply_body = Some(reply.clone());
            if !self.local_settle(&id, Some(reply.clone())) {
                let result = self.make_result(&id, reply);
                self.settle_reply(bus, result);
            }
            self.notify_finished(&id, body, bus, pinned);
            self.remove_job(&id);
            progressed = true;
        }
        progressed
    }
    pub fn settle_records(&mut self) -> Result<bool> {
        if self.records.terminal_flush_error().is_some() {
            return Ok(false);
        }
        match self.records.settle() {
            Ok(changed) => Ok(changed),
            Err(e) => {
                if self.records.terminal_flush_error().is_some() {
                    Ok(true)
                } else {
                    Err(e)
                }
            }
        }
    }
}
