use crate::envelope::Envelope;
use crate::errors::Result;
use crate::job::DEFAULT_ACTIVE_LIMIT;
use crate::mail::{Bus, Inbox};
use crate::pattern::parse_pattern;
use crate::prelude::*;
use alloc::rc::{Rc, Weak};

pub(crate) struct ReplyGrant {
    bus: Bus,
    inbox: Inbox,
}

impl Drop for ReplyGrant {
    fn drop(&mut self) {
        self.bus.unsubscribe_inbox(&self.inbox);
    }
}

pub(crate) struct Front {
    inbox: Inbox,
    address: Option<String>,
    grant: Weak<ReplyGrant>,
}

impl Front {
    pub(crate) fn new() -> Self {
        Self {
            inbox: Inbox::new(DEFAULT_ACTIVE_LIMIT),
            address: None,
            grant: Weak::new(),
        }
    }

    pub(crate) fn retain(&mut self, bus: &Bus) -> Result<Rc<ReplyGrant>> {
        if let Some(grant) = self.grant.upgrade() {
            return Ok(grant);
        }
        if self.address.is_none() {
            let (_, address) = bus.next_reply_address()?;
            self.address = Some(address);
        }
        let address = self.address.as_deref().expect("just derived");
        bus.subscribe(address, parse_pattern(address)?, self.inbox.clone());
        let grant = Rc::new(ReplyGrant {
            bus: bus.clone(),
            inbox: self.inbox.clone(),
        });
        self.grant = Rc::downgrade(&grant);
        Ok(grant)
    }

    pub(crate) fn address(&self) -> &str {
        self.address
            .as_deref()
            .expect("a retained route has an address")
    }

    pub(super) fn ready(&self) -> bool {
        self.inbox.has_readable()
    }

    pub(super) fn try_recv(&self) -> Option<Envelope> {
        self.inbox.receiver().try_recv()
    }

    pub(super) fn retire(&self, abandoned: &mut Vec<Envelope>) {
        abandoned.extend(self.inbox.retire());
    }

    pub(super) fn discard(&self) {
        self.inbox.retire();
    }
}
