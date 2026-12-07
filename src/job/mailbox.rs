use crate::envelope::Envelope;
use crate::errors::{EbaError, Result};
use crate::mail::Bus;
use crate::prelude::*;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Idle,
    Checked,
    Advanced,
}
struct Group {
    items: Vec<Envelope>,
}
pub struct Mailbox {
    limit: usize,
    count: usize,
    groups: BTreeMap<String, Group>,
    candidates: Vec<String>,
    buried: Vec<Envelope>,
}
impl Mailbox {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            count: 0,
            groups: BTreeMap::new(),
            candidates: Vec::new(),
            buried: Vec::new(),
        }
    }
    fn mark_candidate(&mut self, topic: String) {
        if !self.candidates.contains(&topic) {
            self.candidates.push(topic);
        }
    }
    fn unmark_candidate(&mut self, topic: &str) {
        if let Some(pos) = self.candidates.iter().position(|t| t == topic) {
            self.candidates.remove(pos);
        }
    }
    pub fn len(&self) -> usize {
        self.count
    }
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
    pub fn has_room(&self) -> bool {
        self.count < self.limit
    }
    fn is_head(group: &Group, envelope: &Envelope) -> bool {
        group.items.first().map(|e| &e.header.id) == Some(&envelope.header.id)
    }
    pub fn send(&mut self, bus: &Bus, envelope: Envelope) -> Result<bool> {
        if self.groups.contains_key(&envelope.header.topic) {
            self.park(envelope)?;
            return Ok(true);
        }
        match bus.publish(&envelope) {
            Ok(false) if bus.waiting(envelope.correlation_id().map(|s| s.as_str())) => {
                Err(EbaError::Delivery("result publication failed".into()))
            }
            Ok(delivered) => Ok(delivered),
            Err(EbaError::MailboxFull(_)) => {
                self.park(envelope)?;
                Ok(true)
            }
            Err(_) => Err(EbaError::Delivery("result publication failed".into())),
        }
    }
    fn park(&mut self, envelope: Envelope) -> Result<()> {
        if !self.has_room() {
            return Err(EbaError::MailboxBusy(crate::errors::MAILBOX_BUSY.into()));
        }
        let topic = envelope.header.topic.clone();
        let first = !self.groups.contains_key(&topic);
        self.groups
            .entry(topic.clone())
            .or_insert(Group { items: Vec::new() })
            .items
            .push(envelope);
        self.count += 1;
        if first {
            self.mark_candidate(topic);
        }
        Ok(())
    }
    pub fn rearm(&mut self, envelope: &Envelope) {
        let topic = &envelope.header.topic;
        if self
            .groups
            .get(topic)
            .is_some_and(|group| Self::is_head(group, envelope))
        {
            self.mark_candidate(topic.clone());
        } else {
            self.unmark_candidate(topic);
        }
    }
    pub fn bury(&mut self, envelope: &Envelope) -> Option<Envelope> {
        let topic = &envelope.header.topic;
        let buried = {
            let group = self.groups.get_mut(topic)?;
            if !Self::is_head(group, envelope) {
                return None;
            }
            group.items.remove(0)
        };
        self.count = self.count.saturating_sub(1);
        self.unmark_candidate(topic);
        let group_empty = self
            .groups
            .get(topic)
            .map(|g| g.items.is_empty())
            .unwrap_or(true);
        if group_empty {
            self.groups.remove(topic);
        } else {
            self.mark_candidate(topic.clone());
        }
        Some(buried)
    }
    pub fn flush_one(&mut self, bus: &Bus) -> (Step, Option<Envelope>) {
        let Some(topic) = self.candidates.first().cloned() else {
            return (Step::Idle, None);
        };
        self.unmark_candidate(&topic);
        let Some(envelope) = self
            .groups
            .get(&topic)
            .and_then(|g| g.items.first().cloned())
        else {
            return (Step::Idle, None);
        };
        match bus.publish(&envelope) {
            Ok(true) => {
                self.groups.get_mut(&topic).unwrap().items.remove(0);
                self.count = self.count.saturating_sub(1);
                if self
                    .groups
                    .get(&topic)
                    .map(|g| g.items.is_empty())
                    .unwrap_or(false)
                {
                    self.groups.remove(&topic);
                } else {
                    self.mark_candidate(topic);
                }
                (Step::Advanced, Some(envelope))
            }
            Ok(false) => {
                if bus.waiting(envelope.correlation_id().map(|s| s.as_str())) {
                    if let Some(letter) = self.bury(&envelope) {
                        self.buried.push(letter);
                    }
                    (Step::Checked, None)
                } else {
                    self.groups.get_mut(&topic).unwrap().items.remove(0);
                    self.count = self.count.saturating_sub(1);
                    let empty = self
                        .groups
                        .get(&topic)
                        .map(|g| g.items.is_empty())
                        .unwrap_or(false);
                    if empty {
                        self.groups.remove(&topic);
                    } else {
                        self.mark_candidate(topic);
                    }
                    (Step::Advanced, Some(envelope))
                }
            }
            Err(EbaError::MailboxFull(_)) => {
                self.mark_candidate(topic);
                (Step::Checked, None)
            }
            Err(_) => {
                if let Some(letter) = self.bury(&envelope) {
                    self.buried.push(letter);
                }
                (Step::Checked, None)
            }
        }
    }
    pub fn take_buried(&mut self) -> Vec<Envelope> {
        core::mem::take(&mut self.buried)
    }
    pub fn drain(&mut self) -> Vec<Envelope> {
        let mut out = Vec::new();
        for group in self.groups.values_mut() {
            out.append(&mut group.items);
        }
        self.groups.clear();
        self.candidates.clear();
        self.count = 0;
        out.append(&mut self.buried);
        out
    }
}
