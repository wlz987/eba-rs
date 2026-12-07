use crate::envelope::EnvelopeId;
use crate::errors::EbaError;
use crate::job::job::WaitCondition;
use crate::mail::Bus;
use crate::prelude::*;
use crate::trace::{TraceEvent, WaitOutcome};

use super::{run_hook, Core};

pub(super) struct Continuation {
    pub(super) owner: EnvelopeId,
    condition: WaitCondition,
}

enum ResumeInput<'a> {
    Ready,
    RecordFailed { target: u64, error: &'a EbaError },
}

impl Core {
    pub(super) fn arm_continuation(&mut self, owner: &EnvelopeId, condition: WaitCondition) {
        let key = self.next_continuation;
        self.next_continuation = key.checked_add(1).expect("continuation keys exhausted");
        self.continuations.insert(
            key,
            Continuation {
                owner: owner.clone(),
                condition,
            },
        );
        if let Some(trace) = self.trace() {
            let actor = self.actor_id.clone();
            let job = owner.clone();
            trace.record(|| TraceEvent::WaitArmed {
                actor,
                job,
                condition,
            });
        }
    }

    pub(super) fn has_continuation(&self, owner: &EnvelopeId) -> bool {
        self.continuations.values().any(|c| &c.owner == owner)
    }

    pub fn next_timer_ms(&self) -> Option<u64> {
        self.continuations
            .values()
            .filter_map(|c| match c.condition {
                WaitCondition::Timer(t) => Some(t),
                WaitCondition::Durable(_) => None,
            })
            .min()
    }

    pub(super) fn resume_timer_waits(&mut self, bus: &Bus, pinned: u64) -> bool {
        let now = self.live_now(pinned);
        self.resume_ready(bus, pinned, |cond| match cond {
            WaitCondition::Timer(t) if t <= now => Some(ResumeInput::Ready),
            _ => None,
        })
    }

    pub(crate) fn resume_record_waits(&mut self, bus: &Bus, pinned: u64) -> bool {
        let durable = self.records.durable();
        let terminal = self.records.terminal_flush_error().cloned();
        self.resume_ready(bus, pinned, |condition| match condition {
            WaitCondition::Durable(target) if target <= durable => Some(ResumeInput::Ready),
            WaitCondition::Durable(target) => terminal
                .as_ref()
                .map(|error| ResumeInput::RecordFailed { target, error }),
            WaitCondition::Timer(_) => None,
        })
    }

    fn resume_ready<'a>(
        &mut self,
        bus: &Bus,
        pinned: u64,
        ready: impl Fn(WaitCondition) -> Option<ResumeInput<'a>>,
    ) -> bool {
        let eligible: Vec<(u64, ResumeInput<'a>)> = self
            .continuations
            .iter()
            .filter_map(|(&key, cont)| ready(cont.condition).map(|input| (key, input)))
            .collect();

        let mut processed = false;

        for (key, input) in eligible {
            let Some(cont) = self.continuations.remove(&key) else {
                continue;
            };

            let Some(job) = self.jobs.get_mut(&cont.owner) else {
                continue;
            };
            if let Some(trace) = self.trace.as_ref() {
                let actor = self.actor_id.clone();
                let owner = cont.owner.clone();
                let outcome = match &input {
                    ResumeInput::Ready => WaitOutcome::Resumed,
                    ResumeInput::RecordFailed { .. } => WaitOutcome::RecordFailed,
                };
                let condition = cont.condition;
                trace.record(|| TraceEvent::WaitConsumed {
                    actor,
                    job: owner,
                    condition,
                    outcome,
                });
            }
            let decision = run_hook(
                job,
                self.actor_id.clone(),
                self.reply_to.clone(),
                self.id_gen.as_ref(),
                |hooks, ctx| match input {
                    ResumeInput::Ready => {
                        ctx.set_resumed_wait(cont.condition);
                        let returned = hooks.try_on_resume(ctx)?;
                        Ok(ctx.collect(returned))
                    }
                    ResumeInput::RecordFailed { target, error } => {
                        let returned = hooks.try_on_record_failed(ctx, target, error)?;
                        Ok(ctx.collect(returned))
                    }
                },
            );
            self.commit_hook(&cont.owner, decision, bus, pinned);
            processed = true;
        }

        processed
    }
}
