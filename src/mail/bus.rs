use super::{Inbox, RequestDelivery, Routes, Subscription};
use crate::envelope::{Address, Envelope};
use crate::errors::{EbaError, Result};
use crate::pattern::Pattern;
use crate::prelude::*;
use crate::record::dedup_key;
use crate::schema::SchemaRegistry;

struct Admission<'a> {
    targets: Vec<&'a Subscription>,
    key: String,
}

#[derive(Clone, Debug)]
pub(crate) enum AdmissionRejection {
    Schema(EbaError),
    Trust,
    Ambiguous,
    RouteChanged,
    Duplicate,
    Mailbox,
}

impl From<AdmissionRejection> for EbaError {
    fn from(rejection: AdmissionRejection) -> Self {
        match rejection {
            AdmissionRejection::Schema(error) => error,
            AdmissionRejection::Trust => EbaError::EnvelopeBuild("from is not trusted".into()),
            AdmissionRejection::Ambiguous => {
                EbaError::AmbiguousRoute("request target is ambiguous".into())
            }
            AdmissionRejection::RouteChanged => EbaError::Delivery("request route changed".into()),
            AdmissionRejection::Duplicate => EbaError::EnvelopeBuild("duplicate message".into()),
            AdmissionRejection::Mailbox => EbaError::MailboxFull("target inbox full".into()),
        }
    }
}

const RETAINED_LIMIT: usize = 256;

struct Retained {
    home: u64,
    envelope: Envelope,
    returnable: bool,
}

enum Placement {
    Moved(Vec<Inbox>),
    Full,
}

fn place_migrated(routes: &Routes, envelope: &Envelope, home: u64) -> Placement {
    let targets: Vec<Inbox> = routes
        .distinct_matches(&envelope.header.topic)
        .into_iter()
        .map(|sub| sub.inbox.clone())
        .filter(|inbox| !inbox.is_closed() && !inbox.bound_to(home))
        .collect();
    let kind = envelope.header.address.kind();
    if targets.iter().any(|inbox| !inbox.can_enqueue(kind)) {
        return Placement::Full;
    }
    for inbox in &targets {
        inbox.enqueue_quiet(envelope.clone());
    }
    Placement::Moved(targets)
}

pub struct TrustPolicy {
    allows: Box<dyn Fn(&str) -> bool>,
}
impl TrustPolicy {
    pub fn new(allows: Box<dyn Fn(&str) -> bool>) -> Self {
        Self { allows }
    }
    pub fn allows(&self, from: &str) -> bool {
        (self.allows)(from)
    }
}
pub struct ClaimToken(Rc<()>);
struct BusState {
    routes: RefCell<Routes>,
    dedup: RefCell<crate::record::DedupWindow>,
    trust: RefCell<Option<Rc<TrustPolicy>>>,
    owner: RefCell<Option<(u64, Rc<()>)>>,
    retained: RefCell<VecDeque<Retained>>,
    retained_limit: usize,
    waits: RefCell<BTreeSet<String>>,
    epoch: Cell<u64>,
}
#[derive(Clone)]
pub struct Bus {
    state: Rc<BusState>,
    schemas: Option<Rc<SchemaRegistry>>,
}
impl Bus {
    pub fn abandon_deliveries(&self, home: Option<u64>) -> Vec<Envelope> {
        let mut retained = self.state.retained.borrow_mut();
        let mut out = Vec::new();
        for _ in 0..retained.len() {
            let entry = retained
                .pop_front()
                .expect("bounded by the starting length");
            if home.is_none() || home == Some(entry.home) {
                out.push(entry.envelope);
            } else {
                retained.push_back(entry);
            }
        }
        out
    }
    pub fn new() -> Self {
        Self::with_schemas(None)
    }
    pub fn with_schemas(schemas: Option<Rc<SchemaRegistry>>) -> Self {
        Self::with_delivery_limit(schemas, RETAINED_LIMIT)
    }
    pub fn with_delivery_limit(schemas: Option<Rc<SchemaRegistry>>, retained_limit: usize) -> Self {
        Self {
            state: Rc::new(BusState {
                routes: RefCell::new(Routes::new()),
                dedup: RefCell::new(crate::record::DedupWindow::new(1024)),
                trust: RefCell::new(None),
                owner: RefCell::new(None),
                retained: RefCell::new(VecDeque::new()),
                retained_limit,
                waits: RefCell::new(BTreeSet::new()),
                epoch: Cell::new(0),
            }),
            schemas,
        }
    }
    pub fn set_trust_policy(&self, policy: Option<TrustPolicy>) {
        *self.state.trust.borrow_mut() = policy.map(Rc::new);
    }
    pub fn subscribe(&self, actor: &str, pattern: Pattern, inbox: Inbox) {
        self.state
            .routes
            .borrow_mut()
            .subscribe(actor, pattern, inbox);
    }
    pub(crate) fn next_reply_address(&self) -> Result<(u64, String)> {
        let next = self
            .state
            .epoch
            .get()
            .checked_add(1)
            .ok_or_else(|| EbaError::SeqExhausted("reply address epoch exhausted".into()))?;
        self.state.epoch.set(next);
        Ok((next, format!("{}.r{next}", crate::SYS_REPLY)))
    }
    pub fn unsubscribe(&self, actor: &str) {
        self.state
            .routes
            .borrow_mut()
            .unsubscribe(|sub| sub.actor == actor);
    }

    pub(crate) fn unsubscribe_inbox(&self, inbox: &Inbox) {
        self.state
            .routes
            .borrow_mut()
            .unsubscribe(|sub| sub.inbox.same_inbox(inbox));
    }
    pub fn subscription_count(&self, topic: &str, inbox: &Inbox) -> usize {
        self.state.routes.borrow().subscription_count(topic, inbox)
    }
    pub(crate) fn unique_target_inbox(&self, topic: &str) -> Option<Inbox> {
        let routes = self.state.routes.borrow();
        let targets = routes.distinct_matches(topic);
        (targets.len() == 1).then(|| targets[0].inbox.clone())
    }
    fn preflight<'a>(
        &self,
        routes: &'a Routes,
        envelope: &Envelope,
        expected_inbox: Option<&Inbox>,
    ) -> core::result::Result<Option<Admission<'a>>, AdmissionRejection> {
        let targets = routes.distinct_matches(&envelope.header.topic);
        if targets.is_empty() {
            return match expected_inbox {
                None => Ok(None),
                Some(_) => Err(AdmissionRejection::RouteChanged),
            };
        }
        if matches!(envelope.header.address, Address::Request { .. }) && targets.len() > 1 {
            return Err(AdmissionRejection::Ambiguous);
        }
        if let Some(expected) = expected_inbox {
            if !targets[0].inbox.same_inbox(expected) {
                return Err(AdmissionRejection::RouteChanged);
            }
        }
        let key = dedup_key(&envelope.header.from, &envelope.header.id);
        if self.state.dedup.borrow().has(&key) {
            return match expected_inbox {
                None => Ok(None),
                Some(_) => Err(AdmissionRejection::Duplicate),
            };
        }
        let kind = envelope.header.address.kind();
        if targets.iter().any(|sub| !sub.inbox.can_enqueue(kind)) {
            return Err(AdmissionRejection::Mailbox);
        }
        Ok(Some(Admission { targets, key }))
    }

    pub(crate) fn admit_local(
        &self,
        envelope: Envelope,
        expected_inbox: &Inbox,
    ) -> core::result::Result<(Envelope, String), AdmissionRejection> {
        let owned = match &self.schemas {
            Some(schemas) => schemas.migrate_envelope(&envelope),
            None => Ok(envelope),
        }
        .map_err(AdmissionRejection::Schema)?;
        self.check_trust(&owned)
            .map_err(|_| AdmissionRejection::Trust)?;
        let routes = self.state.routes.borrow();
        let admission = self.preflight(&routes, &owned, Some(expected_inbox))?;
        let admission = admission.expect("a local admission has a target and a fresh identity");
        Ok((owned, admission.key))
    }
    pub(crate) fn accept_local(&self, key: String) {
        self.state.dedup.borrow_mut().accept(key);
    }
    pub fn hold_wait(&self, request_id: impl Into<String>) -> bool {
        if self.state.owner.borrow().is_some() {
            return false;
        }
        self.state.waits.borrow_mut().insert(request_id.into());
        true
    }
    pub fn release_wait(&self, request_id: &str) -> bool {
        if self.state.owner.borrow().is_some() {
            return false;
        }
        self.state.waits.borrow_mut().remove(request_id);
        true
    }
    pub fn waiting(&self, request_id: Option<&str>) -> bool {
        request_id.is_some_and(|id| self.state.waits.borrow().contains(id))
    }
    pub fn claim(&self, owner_id: u64) -> Result<ClaimToken> {
        if self.state.owner.borrow().is_some() {
            return Err(EbaError::Reentrant(
                "bus already belongs to a runtime".into(),
            ));
        }
        let token = Rc::new(());
        *self.state.owner.borrow_mut() = Some((owner_id, token.clone()));
        Ok(ClaimToken(token))
    }

    pub fn release(&self, token: ClaimToken) {
        let mut owner = self.state.owner.borrow_mut();
        if let Some((_, t)) = owner.as_ref() {
            if Rc::ptr_eq(t, &token.0) {
                *owner = None;
            }
        }
    }

    pub fn owner(&self) -> Option<u64> {
        self.state.owner.borrow().as_ref().map(|(id, _)| *id)
    }
    fn migrate<'a>(&'a self, envelope: &'a Envelope) -> Result<alloc::borrow::Cow<'a, Envelope>> {
        match &self.schemas {
            Some(s) => Ok(alloc::borrow::Cow::Owned(s.migrate_envelope(envelope)?)),
            None => Ok(alloc::borrow::Cow::Borrowed(envelope)),
        }
    }
    fn check_trust(&self, envelope: &Envelope) -> Result<()> {
        let policy = self.state.trust.borrow().clone();
        match policy {
            Some(policy) => envelope.check_trust(&policy),
            None => Ok(()),
        }
    }

    fn wake_all(targets: &[Inbox]) {
        for inbox in targets {
            inbox.mark_read_prepare();
        }
        for inbox in targets {
            inbox.mark_read_external();
        }
    }
    pub fn publish(&self, envelope: &Envelope) -> Result<bool> {
        let (targets, _) = self.publish_inner(envelope, false)?;
        Self::wake_all(&targets);
        Ok(!targets.is_empty())
    }

    pub(crate) fn publish_request(&self, envelope: &Envelope) -> Result<Option<RequestDelivery>> {
        debug_assert!(
            matches!(envelope.header.address, Address::Request { .. }),
            "publish_request takes a Request letter"
        );
        let (_, receipt) = self.publish_inner(envelope, true)?;
        Ok(receipt)
    }

    fn publish_inner(
        &self,
        envelope: &Envelope,
        tracked: bool,
    ) -> Result<(Vec<Inbox>, Option<RequestDelivery>)> {
        let snap = self.migrate(envelope)?;
        self.check_trust(&snap)?;

        let (targets, key) = {
            let routes = self.state.routes.borrow();
            let admission = match self.preflight(&routes, &snap, None) {
                Ok(Some(admission)) => admission,
                Ok(None) => return Ok((Vec::new(), None)),
                Err(AdmissionRejection::Ambiguous) => {
                    return Err(EbaError::AmbiguousRoute(format!(
                        "request topic {} matches several subscribers",
                        snap.header.topic
                    )))
                }
                Err(AdmissionRejection::Mailbox) => {
                    return Err(EbaError::MailboxFull("target inbox full".into()))
                }
                Err(rejection) => unreachable!("publish has no expected target: {rejection:?}"),
            };
            let targets: Vec<Inbox> = admission
                .targets
                .into_iter()
                .map(|sub| sub.inbox.clone())
                .collect();
            (targets, admission.key)
        };

        let tracked = tracked && matches!(snap.header.address, Address::Request { .. });
        let mut receipt = None;
        for inbox in &targets {
            let mut letter = snap.clone().into_owned();
            if tracked {
                let tag = letter.track_delivery();
                receipt = Some(RequestDelivery {
                    inbox: inbox.clone(),
                    id: letter.header.id.clone(),
                    tag,
                });
            }
            if !inbox.enqueue_quiet(letter) {
                debug_assert!(false, "capacity was checked before the fanout");
            }
        }
        self.state.dedup.borrow_mut().accept(key);
        Ok((targets, receipt))
    }
    pub fn tell(&self, envelope: &Envelope) -> Result<usize> {
        let snap = self.migrate(envelope)?;
        self.check_trust(&snap)?;
        let (targets, dropped) = {
            let routes = self.state.routes.borrow();
            let kind = snap.header.address.kind();
            let mut targets = Vec::new();
            let mut dropped = 0;
            for sub in routes.distinct_matches(&snap.header.topic) {
                if sub.inbox.can_enqueue(kind) {
                    targets.push(sub.inbox.clone());
                } else {
                    dropped += 1;
                }
            }
            (targets, dropped)
        };
        for inbox in &targets {
            inbox.enqueue_quiet(snap.clone().into_owned());
        }
        Self::wake_all(&targets);
        Ok(dropped)
    }
    pub fn publish_latest(&self, envelope: &Envelope) -> Result<bool> {
        if !matches!(envelope.header.address, Address::Event) {
            return Err(EbaError::EnvelopeBuild(format!(
                "publish_latest requires an event, got {}",
                envelope.header.address.kind()
            )));
        }
        let snap = self.migrate(envelope)?;
        self.check_trust(&snap)?;
        let targets: Vec<Inbox> = self
            .state
            .routes
            .borrow()
            .distinct_matches(&snap.header.topic)
            .into_iter()
            .map(|sub| sub.inbox.clone())
            .collect();
        if targets.is_empty() {
            return Ok(false);
        }
        if targets.iter().any(|inbox| !inbox.admits_latest(&snap)) {
            return Err(EbaError::MailboxFull("target inbox full".into()));
        }
        for inbox in &targets {
            if !inbox.enqueue_latest_quiet(snap.clone().into_owned()) {
                debug_assert!(false, "latest capacity was checked before the fanout");
            }
        }
        Self::wake_all(&targets);
        Ok(true)
    }
    fn retain(
        &self,
        home: u64,
        envelope: alloc::borrow::Cow<'_, Envelope>,
        returnable: bool,
    ) -> Result<()> {
        let mut retained = self.state.retained.borrow_mut();
        if retained.len() >= self.state.retained_limit {
            let id = &envelope.header.id;
            let from = &envelope.header.from;
            return Err(EbaError::Backpressure(format!(
                "delivery retained full limit={} id={} from={}",
                self.state.retained_limit, id, from
            )));
        }
        retained.push_back(Retained {
            home,
            envelope: envelope.into_owned(),
            returnable,
        });
        Ok(())
    }
    pub fn deliver(&self, envelope: &Envelope, home: u64) -> Result<bool> {
        let migrated = self.migrate(envelope)?;
        let placement = {
            let routes = self.state.routes.borrow();
            place_migrated(&routes, &migrated, home)
        };
        let landed = match placement {
            Placement::Moved(landed) if !landed.is_empty() => landed,
            Placement::Moved(_) => {
                self.retain(home, migrated, true)?;
                return Ok(false);
            }
            Placement::Full => {
                self.retain(home, migrated, false)?;
                return Ok(false);
            }
        };
        Self::wake_all(&landed);
        Ok(true)
    }
    pub fn flush_pending_deliveries(&self) -> (usize, usize) {
        let start_len = self.state.retained.borrow().len();
        let mut wakes = Vec::new();
        let mut landed = 0;
        for _ in 0..start_len {
            let Some(entry) = self.state.retained.borrow_mut().pop_front() else {
                break;
            };
            if entry.returnable {
                self.state.retained.borrow_mut().push_back(entry);
                continue;
            }
            let placement = {
                let routes = self.state.routes.borrow();
                place_migrated(&routes, &entry.envelope, entry.home)
            };
            let mut retained = self.state.retained.borrow_mut();
            match placement {
                Placement::Moved(targets) if !targets.is_empty() => {
                    landed += 1;
                    wakes.extend(targets);
                }
                Placement::Moved(_) => retained.push_back(Retained {
                    returnable: true,
                    ..entry
                }),
                Placement::Full => retained.push_back(entry),
            }
        }
        Self::wake_all(&wakes);
        let still_waiting = self
            .state
            .retained
            .borrow()
            .iter()
            .filter(|entry| !entry.returnable)
            .count();
        (landed, still_waiting)
    }
}
impl Default for Bus {
    fn default() -> Self {
        Self::new()
    }
}
