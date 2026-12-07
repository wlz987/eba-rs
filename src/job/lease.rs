use crate::errors::Result;
use crate::prelude::*;
use crate::value::{err_payload, has_result_shape, Value};
#[derive(Clone, Default)]
pub struct LeaseOptions {
    pub deadline_ms: Option<u64>,
    pub budget_ms: Option<u64>,
}
struct LeaseState {
    body: Option<Value>,
    closed: bool,
    aborted: bool,
    deadline_ms: Option<u64>,
    budget_ms: Option<u64>,
    spent: u64,
    owner: Option<String>,
}
#[derive(Clone)]
pub struct Lease {
    state: Rc<RefCell<LeaseState>>,
}
impl Lease {
    pub fn new(options: LeaseOptions) -> Self {
        Self {
            state: Rc::new(RefCell::new(LeaseState {
                body: None,
                closed: false,
                aborted: false,
                deadline_ms: options.deadline_ms,
                budget_ms: options.budget_ms,
                spent: 0,
                owner: None,
            })),
        }
    }
    pub fn bind(&self, owner: impl Into<String>) {
        self.state.borrow_mut().owner = Some(owner.into());
    }
    pub(crate) fn shares_slot(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.state, &other.state)
    }
    pub fn is_bound_to(&self, owner: &str) -> bool {
        self.state.borrow().owner.as_deref() == Some(owner)
    }
    pub fn is_bound(&self) -> bool {
        self.state.borrow().owner.is_some()
    }
    pub fn deadline_ms(&self) -> Option<u64> {
        self.state.borrow().deadline_ms
    }
    pub fn remaining_ms(&self, _now: u64) -> Option<i64> {
        let s = self.state.borrow();
        s.budget_ms.map(|b| b as i64 - s.spent as i64)
    }
    pub fn expired(&self, now: u64) -> bool {
        let s = self.state.borrow();
        s.deadline_ms.map(|d| d <= now).unwrap_or(false)
    }
    pub fn consume(&self, ms: u64) -> bool {
        let mut s = self.state.borrow_mut();
        match s.budget_ms {
            Some(budget) => {
                s.spent = s.spent.saturating_add(ms);
                s.spent <= budget
            }
            None => true,
        }
    }
    pub fn is_aborted(&self) -> bool {
        self.state.borrow().aborted
    }
    pub fn is_settled(&self) -> bool {
        self.state.borrow().body.is_some()
    }
    pub fn is_closed(&self) -> bool {
        self.state.borrow().closed
    }
    pub fn settle(&self, body: Value) -> Result<()> {
        self.send(body)
    }
    pub fn send(&self, body: Value) -> Result<()> {
        let mut s = self.state.borrow_mut();
        if s.closed {
            return Err(crate::errors::EbaError::LeasePending("lease closed".into()));
        }
        if s.aborted {
            return Ok(());
        }
        if s.body.is_some() {
            return Err(crate::errors::EbaError::LeasePending(
                "lease already settled".into(),
            ));
        }
        if !has_result_shape(&body) {
            return Err(crate::errors::EbaError::Other("invalid result body".into()));
        }
        s.body = Some(body.clone());
        Ok(())
    }
    pub fn fail(&self, error: impl Into<String>) -> Result<()> {
        self.send(err_payload(error))
    }
    pub fn revoke(&self, error: impl Into<String>) -> bool {
        self.cancel(error)
    }
    pub fn cancel(&self, error: impl Into<String>) -> bool {
        let mut s = self.state.borrow_mut();
        if s.closed || s.body.is_some() {
            return false;
        }
        s.body = Some(err_payload(error));
        s.aborted = true;
        true
    }
    pub fn abort(&self) -> bool {
        let mut s = self.state.borrow_mut();
        if s.aborted {
            return false;
        }
        s.aborted = true;
        true
    }
    pub fn take(&self) -> Option<Value> {
        self.state.borrow().body.clone()
    }
    pub fn peek(&self) -> Option<Value> {
        self.state.borrow().body.clone()
    }
    pub fn close(&self) {
        self.state.borrow_mut().closed = true;
    }
}
