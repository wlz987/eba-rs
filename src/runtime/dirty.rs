use crate::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Change {
    Wake { requeue: bool },
    Clear { seen_wake: bool },
    Unbind,
}

#[derive(Default)]
pub(super) struct Dirty {
    order: VecDeque<u64>,
    changes: BTreeMap<u64, Change>,
}

impl Dirty {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn wake(&mut self, id: u64) {
        match self.changes.get(&id).copied() {
            Some(Change::Wake { .. } | Change::Unbind) => {}
            Some(Change::Clear { .. }) => self.replace(id, Change::Wake { requeue: true }),
            None => self.insert(id, Change::Wake { requeue: false }),
        }
    }

    pub(super) fn clear(&mut self, id: u64) {
        match self.changes.get(&id).copied() {
            Some(Change::Unbind) => {}
            Some(Change::Clear { .. }) => {}
            Some(Change::Wake { .. }) => self.replace(id, Change::Clear { seen_wake: true }),
            None => self.insert(id, Change::Clear { seen_wake: false }),
        }
    }

    pub(super) fn unbind(&mut self, id: u64) {
        if !matches!(self.changes.get(&id), Some(Change::Unbind)) {
            self.replace(id, Change::Unbind);
        }
    }

    pub(super) fn purge(&mut self, id: u64) {
        if self.changes.remove(&id).is_some() {
            self.order.retain(|queued| *queued != id);
        }
    }

    pub(super) fn any(&self, mut matches: impl FnMut(u64) -> bool) -> bool {
        self.changes
            .iter()
            .any(|(&id, change)| matches!(change, Change::Wake { .. }) && matches(id))
    }

    pub(super) fn take_next(&mut self) -> Option<(u64, Change)> {
        while let Some(id) = self.order.pop_front() {
            if let Some(change) = self.changes.remove(&id) {
                return Some((id, change));
            }
        }
        None
    }

    fn insert(&mut self, id: u64, change: Change) {
        self.order.push_back(id);
        self.changes.insert(id, change);
    }

    fn replace(&mut self, id: u64, change: Change) {
        self.order.retain(|queued| *queued != id);
        self.order.push_back(id);
        self.changes.insert(id, change);
    }
}
