use super::{run_hook, Core, HostState};
use crate::job::job::{Job, Lifecycle};
use crate::mail::Bus;

impl Core {
    pub fn wants_pump(&self) -> bool {
        self.signal.has(crate::notify::READ)
            || self.signal.has(crate::notify::TIMER)
            || self.signal.has(crate::notify::WORK)
            || self.signal.has(crate::notify::DELIVERY)
            || !self.queue.is_empty()
            || !self.mailbox.is_empty()
    }
    pub fn has_work(&self) -> bool {
        self.signal.has(crate::notify::READ)
            || !self.queue.is_empty()
            || !self.mailbox.is_empty()
            || !self.jobs.is_empty()
            || !self.held.is_empty()
            || self.leases.size() > 0
            || !self.continuations.is_empty()
            || self.pending_error.is_some()
            || self.close_requested
            || !self.buried.is_empty()
            || self.has_cancellations()
            || (self.records.terminal_flush_error().is_none()
                && (self.records.pending() > 0
                    || (self.records.last_seq() != 0
                        && self.records.last_seq() > self.records.durable())))
    }
    pub fn begin_drain(&mut self) {
        if self.state == HostState::Running {
            self.state = HostState::Draining;
        }
    }
    pub fn phase_read(&mut self, bus: &Bus, pinned: u64) -> bool {
        let env = match &self.reader {
            Some(receiver) => receiver.try_recv(),
            None => self.sub.receiver().try_recv(),
        };
        let Some(env) = env else { return false };
        if env.header.address.kind() == "diagnostic" {
            return true;
        }
        if env.header.address.kind() == "result" {
            match self.local_read_wire(&env) {
                Ok(Some(item)) => {
                    self.resume_owned(item, bus, pinned);
                }
                Ok(None) => self.resume(bus, &env, pinned),
                Err(error) => self.abandon_result(&env, error),
            }
        } else if self.queue.len() < self.queue_limit {
            self.queue.push_back(env);
        } else {
            self.reject_root(bus, &env, "queue_full");
            self.rejected_count += 1;
        }
        true
    }
    pub fn phase_work(&mut self, bus: &Bus, pinned: u64) -> bool {
        let Some(root) = self.queue.pop_front() else {
            return false;
        };
        if self.state != HostState::Running {
            self.reject_root(bus, &root, "host_draining");
            self.rejected_count += 1;
            return true;
        }
        if self.jobs.len() >= self.active_limit {
            self.reject_root(bus, &root, "active_full");
            self.rejected_count += 1;
            return true;
        }
        let root_id = root.header.id.clone();
        if self.jobs.contains_key(&root_id) {
            self.reject_root(bus, &root, "adoption_failed");
            self.rejected_count += 1;
            return true;
        }
        let tagged = self.local_is_tagged(&root);
        let actor = self.actor_id.clone();
        let ticket = self.local_claim(&root, &actor, &root_id, self.live_now(pinned));
        if tagged && ticket.is_none() {
            return true;
        }
        let hooks = (self.make_job)(&root);
        let mut job = Job::new(root, hooks, 100);
        job.state.local = ticket;
        job.state.transition(Lifecycle::Active);
        let reply_to = self.reply_to.clone();
        let decision = {
            run_hook(
                &mut job,
                self.actor_id.clone(),
                reply_to,
                self.id_gen.as_ref(),
                |hooks, ctx| {
                    let returned = hooks.try_begin(ctx)?;
                    Ok(ctx.collect(returned))
                },
            )
        };
        self.jobs.insert(root_id.clone(), job);
        self.commit_hook(&root_id, decision, bus, pinned);
        true
    }
    pub fn phase_timer(&mut self, bus: &Bus, pinned: u64) -> bool {
        self.resume_timer_waits(bus, pinned)
    }
    pub fn phase_delivery(&mut self, bus: &Bus) -> bool {
        if self.mailbox.is_empty() {
            return false;
        }
        let mut progressed = false;
        let budget = self.mailbox.len().min(self.work_budget);
        for _ in 0..budget {
            let (step, _sent) = self.mailbox.flush_one(bus);
            self.buried.append(&mut self.mailbox.take_buried());
            match step {
                crate::job::mailbox::Step::Advanced => {
                    progressed = true;
                }
                crate::job::mailbox::Step::Checked => {}
                crate::job::mailbox::Step::Idle => break,
            }
        }
        progressed
    }
    pub fn pump(&mut self, bus: &Bus, pinned: u64) -> bool {
        self.signal
            .clear(crate::notify::READ | crate::notify::TIMER | crate::notify::WORK);
        let holding =
            !self.held.is_empty() || self.leases.size() > 0 || self.local_owner_wire_count() > 0;
        if holding && self.queue.len() >= self.queue_limit {
            self.sub.pause_work();
        } else {
            self.sub.resume_work();
        }
        if matches!(self.state, HostState::Running | HostState::Draining) && self.sub.is_closed() {
            self.leases.elapse_open();
        }
        let mut progressed = false;
        let mut idle = 0;
        let mut budget = self.work_budget;
        while budget > 0 && idle < crate::IDLE_ROUNDS {
            let phase = self.phase;
            self.phase = (self.phase + 1) % 4;
            let advanced = match phase {
                0 => self.phase_read(bus, pinned),
                1 => self.phase_timer(bus, pinned),
                2 => self.phase_work(bus, pinned),
                _ => self.phase_delivery(bus),
            };
            if advanced {
                progressed = true;
                idle = 0;
                budget -= 1;
            } else {
                idle += 1;
            }
        }
        if budget == 0 && self.sub.has_readable() {
            self.signal.notify(crate::notify::READ);
        }
        progressed
    }
}
