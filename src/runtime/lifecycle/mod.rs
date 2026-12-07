use super::{CloseOutcome, CloseReport, Consume, Runtime, Scope};
use crate::errors::Result;
use crate::job::core::HostState;
use crate::prelude::*;
use crate::time::saturating_now;

impl Runtime {
    pub fn shutdown(&mut self, actor: Option<&str>) {
        if matches!(self.state, HostState::Closing | HostState::Closed) {
            return;
        }
        match actor {
            Some(a) => {
                let core = match self.hosts.get_mut(a) {
                    Some(core) => core,
                    _ => panic!("unknown host: {}", a),
                };
                core.begin_drain();
            }
            None => {
                self.state = HostState::Draining;
                for core in self.hosts.values_mut() {
                    core.begin_drain();
                }
            }
        }
    }
    pub fn close(&mut self, actor: Option<&str>) -> Vec<crate::envelope::Envelope> {
        settled(self.close_with(actor, None, Consume::Roots)).unwrap_or_default()
    }
    pub fn close_checked(&mut self, actor: Option<&str>) -> Result<Vec<crate::envelope::Envelope>> {
        settled(self.close_with(actor, None, Consume::Check))
    }

    pub fn close_report(&mut self, actor: Option<&str>) -> CloseReport {
        self.close_with(actor, None, Consume::Take)
    }

    fn close_with(
        &mut self,
        actor: Option<&str>,
        timeout_ms: Option<u64>,
        consume: Consume,
    ) -> CloseReport {
        match self.close_execute(actor, timeout_ms) {
            CloseOutcome::Selected(selected, current) => self.finish(selected, current, consume),
            CloseOutcome::Unknown(report) => report,
        }
    }

    fn close_execute(&mut self, actor: Option<&str>, timeout_ms: Option<u64>) -> CloseOutcome {
        let cutoff = self.local.borrow().dispatch_cutoff();
        let (scope, targets) = match actor {
            None => (Scope::Global, self.hosts.keys().cloned().collect()),
            Some(a) => match self.hosts.get(a) {
                Some(core) => (Scope::Generation(core.host_id), vec![a.to_string()]),
                None => match self.pending_id(a) {
                    Some(id) => {
                        return CloseOutcome::Selected(Scope::Generation(id), Default::default())
                    }
                    None => return CloseOutcome::Unknown(self.unknown_host(a)),
                },
            },
        };
        let global = scope.is_global();

        let mut current = CloseReport::default();
        if self.state == HostState::Closed {
            self.flush_dispatch_from(if global { 0 } else { cutoff });
            return CloseOutcome::Selected(scope, current);
        }

        if global {
            self.state = HostState::Closing;
            self.local.borrow_mut().close_all("closed");
        } else if !targets.is_empty() {
            self.local
                .borrow_mut()
                .close_target(actor.expect("target present"), "host_closing");
        }

        let pinned = saturating_now(self.clock.as_ref());
        if global {
            self.front.retire(&mut self.abandoned);
        }

        for a in &targets {
            let mut gap = None;
            if let Err(error) = self.retire_host(a, pinned, &mut gap) {
                current.error.get_or_insert(error);
                current.durability_gaps.extend(gap);
            }
        }

        self.drain_local_cancels(pinned);

        if global {
            if self.hosts.is_empty() {
                self.state = HostState::Closed;
            }
            self.release_scope(true);
        }

        self.flush_dispatch_from(if global { 0 } else { cutoff });
        let expired = timeout_ms
            .is_some_and(|ms| saturating_now(self.clock.as_ref()) >= pinned.saturating_add(ms));
        if expired && self.scope_has_work(actor) && !self.has_pending_error(scope) {
            current.error.get_or_insert_with(|| {
                crate::errors::EbaError::Clock("closeAsync timed out".into())
            });
        }
        CloseOutcome::Selected(scope, current)
    }

    fn unknown_host(&self, actor: &str) -> CloseReport {
        let error = match self.state {
            HostState::Running | HostState::Draining | HostState::Closing => Some(
                crate::errors::EbaError::Other(format!("unknown host: {}", actor)),
            ),
            HostState::Closed => None,
        };
        CloseReport {
            abandoned: Vec::new(),
            durability_gaps: Vec::new(),
            error,
        }
    }

    fn has_pending_error(&self, scope: Scope) -> bool {
        self.pending_error_index(scope).is_some()
    }

    fn pending_error_index(&self, scope: Scope) -> Option<usize> {
        self.pending_close
            .iter()
            .position(|entry| scope.holds(entry.host_id) && entry.report.error.is_some())
    }

    pub(super) fn take_pending_error(&mut self, scope: Scope) -> Option<crate::errors::EbaError> {
        let at = self.pending_error_index(scope)?;
        let error = self.pending_close[at].report.error.take();
        if self.pending_close[at].report.is_empty() {
            self.pending_close.remove(at);
        }
        error
    }

    fn scope_has_work(&self, actor: Option<&str>) -> bool {
        match actor {
            None => !self.is_quiescent(),
            Some(a) => self.hosts.get(a).is_some_and(|core| core.has_work()),
        }
    }

    fn finish(&mut self, scope: Scope, mut current: CloseReport, consume: Consume) -> CloseReport {
        if consume != Consume::Take {
            if current.error.is_some() {
                return current;
            }
            match consume {
                Consume::Check => current.error = self.take_pending_error(scope),
                _ => current.error = self.pending_error(scope),
            }
            if current.error.is_some() {
                return current;
            }
        }
        self.deliver(scope, current, consume)
    }

    fn pending_error(&self, scope: Scope) -> Option<crate::errors::EbaError> {
        let at = self.pending_error_index(scope)?;
        self.pending_close[at].report.error.clone()
    }

    fn deliver(&mut self, scope: Scope, mut current: CloseReport, consume: Consume) -> CloseReport {
        self.pending_close.retain_mut(|entry| {
            if !scope.holds(entry.host_id) {
                return true;
            }
            match consume {
                Consume::Take => !current.take_from(&mut entry.report),
                _ => {
                    current.abandoned.append(&mut entry.report.abandoned);
                    !entry.report.is_empty()
                }
            }
        });
        if scope.is_global() {
            current.abandoned.append(&mut self.take_abandoned());
        }
        current
    }

    pub fn take_retired_report(&mut self) -> Option<(String, CloseReport)> {
        let entry = self.pending_close.pop_front()?;
        Some((entry.actor, entry.report))
    }

    fn pending_id(&self, actor: &str) -> Option<u64> {
        self.pending_close
            .iter()
            .rev()
            .find(|entry| entry.actor == actor)
            .map(|entry| entry.host_id)
    }

    fn release_scope(&mut self, keep_roots: bool) {
        if self.claim.is_none() {
            return;
        }
        let roots = self.bus.abandon_deliveries(Some(0));
        if keep_roots {
            self.abandoned.extend(roots);
        }
        self.bus.release(self.claim.take().expect("checked above"));
    }

    pub(super) fn closing_here(&self) -> bool {
        self.state == HostState::Closing
    }

    fn drop_transport(&mut self) {
        if self.claim.is_none() {
            return;
        }
        for core in self.hosts.values_mut() {
            core.sub.retire();
            self.bus.unsubscribe_inbox(&core.sub);
        }
        self.front.discard();

        self.local.borrow_mut().discard_all("closed");

        let receipts = self.local.borrow_mut().take_cancels();
        for receipt in receipts {
            receipt.inbox.remove_delivery(&receipt.tag);
        }

        for core in self.hosts.values_mut() {
            for lease in core.held.values() {
                lease.close();
            }
            core.held.clear();
        }

        self.release_scope(false);
    }

    pub fn close_async_checked(
        &mut self,
        actor: Option<&str>,
        timeout_ms: usize,
    ) -> Result<Vec<crate::envelope::Envelope>> {
        settled(self.close_with(actor, Some(timeout_ms as u64), Consume::Check))
    }

    pub fn close_async(
        &mut self,
        actor: Option<&str>,
        timeout_ms: usize,
    ) -> (Vec<crate::envelope::Envelope>, bool) {
        match settled(self.close_with(actor, Some(timeout_ms as u64), Consume::Roots)) {
            Ok(roots) => {
                let converged = !self.scope_has_work(actor);
                (roots, converged)
            }
            Err(_) => (Vec::new(), false),
        }
    }
}

fn settled(report: CloseReport) -> Result<Vec<crate::envelope::Envelope>> {
    match report.error {
        Some(error) => Err(error),
        None => Ok(report.abandoned),
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        self.drop_transport();
    }
}
