use super::*;

impl LocalBook {
    #[allow(clippy::too_many_arguments)]
    pub fn submit_front(
        &mut self,
        topic: String,
        payload: Value,
        from: String,
        timeout_ms: Option<u64>,
        slot: CompletionSlot,
        pay: Option<Box<dyn FnOnce(Completion)>>,
        now: u64,
        front: &mut Front,
    ) -> Result<Option<Inbox>> {
        if self.over_quota() {
            return Err(EbaError::Backpressure("active_full".into()));
        }
        let managed = self.route_actor(&topic);
        let grant = match managed.is_none() {
            true => Some(front.retain(&self.bus)?),
            false => None,
        };
        let request = make_envelope(MakeEnvelope {
            topic: topic.clone(),
            payload,
            from,
            id_gen: self.id_gen.as_ref(),
            address: Address::Request {
                reply_to: match grant.is_some() {
                    true => front.address(),
                    false => crate::SYS_REPLY,
                }
                .into(),
            },
            cause: None,
            sv: 1,
        })?;
        if self.requests.contains_key(&request.header.id) {
            return Err(EbaError::EnvelopeBuild(format!(
                "duplicate request id: {}",
                request.header.id
            )));
        }
        let deadline = self.deadline_at(timeout_ms, now)?;
        let owner = LocalOwner::Front { slot, pay };
        match managed {
            Some((actor, inbox)) => {
                let tag = self.mint_tag()?;
                self.install(request, (actor, inbox, tag), owner, deadline)
            }
            None => self.install_wire(&request, owner, deadline, now, grant),
        }
    }

    pub(crate) fn install_wire(
        &mut self,
        request: &Envelope,
        owner: LocalOwner,
        deadline: Option<u64>,
        now: u64,
        reply_grant: Option<Rc<ReplyGrant>>,
    ) -> Result<Option<Inbox>> {
        let reply_to = match &request.header.address {
            Address::Request { reply_to } => reply_to,
            _ => unreachable!("a request envelope is validated before landing"),
        };
        let receipt = self.bus.publish_request(request)?;
        let id = request.header.id.clone();
        let topic = request.header.topic.clone();
        let wake = receipt.as_ref().map(|receipt| receipt.inbox.clone());
        let landed = receipt.is_some();
        let record = LocalRequest {
            id: id.clone(),
            seq: self.mint_seq(),
            route: LocalRoute::Wire {
                reply_to: reply_to.into(),
                receipt,
                _reply_grant: reply_grant,
            },
            owner,
            deadline: if landed { deadline } else { Some(now) },
            state: LocalState::Queued,
            claimer: None,
        };
        self.remember_owner(&record);
        self.requests.insert(id.clone(), record);
        self.record_accepted(&topic, &id);
        Ok(wake)
    }

    pub fn admit_job(
        &mut self,
        intent: &Intent,
        owner_host: String,
        owner_job: EnvelopeId,
        deadline: Option<u64>,
        now: u64,
    ) -> Result<Option<Inbox>> {
        if self.over_quota() {
            return Err(EbaError::Backpressure("active_full".into()));
        }
        if self.requests.contains_key(&intent.request.header.id) {
            return Err(EbaError::EnvelopeBuild(format!(
                "duplicate request id: {}",
                intent.request.header.id
            )));
        }
        let owner = LocalOwner::Job {
            host: owner_host,
            job: owner_job,
            stage: intent.stage.clone(),
        };
        match self.route_actor(&intent.request.header.topic) {
            Some((actor, inbox)) => {
                let tag = self.mint_tag()?;
                self.install(intent.request.clone(), (actor, inbox, tag), owner, deadline)
            }
            None => self.install_wire(&intent.request, owner, deadline, now, None),
        }
    }

    pub(crate) fn install(
        &mut self,
        request: Envelope,
        (actor, inbox, tag): (String, Inbox, u64),
        owner: LocalOwner,
        deadline: Option<u64>,
    ) -> Result<Option<Inbox>> {
        let (mut admitted, key) = self.bus.admit_local(request, &inbox)?;
        admitted.set_local_tag(tag);
        let id = admitted.header.id.clone();
        let record = LocalRequest {
            id: id.clone(),
            seq: self.mint_seq(),
            route: LocalRoute::Managed {
                actor: actor.clone(),
                inbox: inbox.clone(),
                tag,
            },
            owner,
            deadline,
            state: LocalState::Queued,
            claimer: None,
        };
        if !inbox.enqueue_quiet(admitted) {
            return Err(EbaError::MailboxFull("target inbox full".into()));
        }
        self.bus.accept_local(key);
        self.tags.insert(tag, id.clone());
        self.remember_owner(&record);
        self.requests.insert(id.clone(), record);
        self.record_accepted(&actor, &id);
        Ok(Some(inbox))
    }
}
