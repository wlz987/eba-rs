use eba_rs::*;

fn opts(deadline: Option<u64>, budget: Option<u64>) -> LeaseOptions {
    LeaseOptions {
        deadline_ms: deadline,
        budget_ms: budget,
    }
}

#[test]
fn lease_budget_charges_and_exhausts() {
    let lease = Lease::new(opts(None, Some(5)));
    assert_eq!(lease.remaining_ms(0), Some(5));
    assert!(lease.consume(3));
    assert_eq!(lease.remaining_ms(0), Some(2));
    assert!(!lease.consume(3));
    assert_eq!(lease.remaining_ms(0), Some(-1));
}

#[test]
fn lease_no_budget_always_consumes() {
    let lease = Lease::new(LeaseOptions::default());
    assert_eq!(lease.remaining_ms(0), None);
    assert!(lease.consume(1000));
    assert!(lease.consume(1000));
}

#[test]
fn lease_expired_at_deadline_inclusive() {
    let lease = Lease::new(opts(Some(10), None));
    assert!(!lease.expired(9));
    assert!(lease.expired(10));
    assert!(lease.expired(11));
    assert!(!Lease::new(LeaseOptions::default()).expired(u64::MAX));
}

#[test]
fn lease_settle_requires_result_shape() {
    let lease = Lease::new(LeaseOptions::default());
    lease.settle(ok_payload(Value::Bool(true))).unwrap();
    assert!(lease.is_settled());
    assert_eq!(lease.take(), Some(ok_payload(Value::Bool(true))));
    assert!(lease.settle(ok_payload(Value::Null)).is_err());
    assert!(Lease::new(LeaseOptions::default())
        .send(Value::Null)
        .is_err());
}

#[test]
fn lease_settle_copies_body_by_value() {
    let lease = Lease::new(LeaseOptions::default());
    let mut body = ok_payload(Value::Int(1));
    lease.settle(body.clone()).unwrap();
    if let Value::Map(ref mut m) = &mut body {
        m.insert("ok".into(), Value::Bool(false));
    }
    assert_eq!(lease.take(), Some(ok_payload(Value::Int(1))));
}

#[test]
fn lease_fail_writes_err_payload() {
    let lease = Lease::new(LeaseOptions::default());
    lease.fail("nope").unwrap();
    let body = lease.take().unwrap();
    assert!(is_result_err(&body));
    assert_eq!(result_error(&body), Some("nope"));
}

#[test]
fn lease_cancel_writes_body_and_aborts() {
    let lease = Lease::new(LeaseOptions::default());
    assert!(lease.cancel("cancelled"));
    assert!(lease.is_settled());
    assert_eq!(result_error(&lease.take().unwrap()), Some("cancelled"));
    assert!(lease.is_aborted());
    assert!(!lease.cancel("other"));
    assert!(Lease::new(LeaseOptions::default()).revoke("revoked"));
}

#[test]
fn lease_abort_only_sets_flag() {
    let lease = Lease::new(LeaseOptions::default());
    assert!(lease.abort());
    assert!(lease.is_aborted());
    assert!(!lease.is_settled());
    assert!(!lease.abort());
    lease.send(ok_payload(Value::Bool(true))).unwrap();
    assert!(!lease.is_settled());
}

#[test]
fn lease_close_rejects_further_settlement() {
    let lease = Lease::new(LeaseOptions::default());
    lease.close();
    assert!(lease.is_closed());
    assert!(lease.send(ok_payload(Value::Null)).is_err());
    assert!(!lease.cancel("x"));
}

#[test]
fn lease_take_peek_do_not_clear() {
    let lease = Lease::new(LeaseOptions::default());
    assert_eq!(lease.take(), None);
    lease.settle(ok_payload(Value::Int(7))).unwrap();
    assert_eq!(lease.peek(), Some(ok_payload(Value::Int(7))));
    assert_eq!(lease.take(), Some(ok_payload(Value::Int(7))));
    assert!(lease.is_settled());
}

#[test]
fn lease_bind_owner() {
    let lease = Lease::new(LeaseOptions::default());
    assert!(!lease.is_bound());
    lease.bind("owner-x");
    assert!(lease.is_bound());
    assert!(lease.is_bound_to("owner-x"));
    assert!(!lease.is_bound_to("other"));
}

#[test]
fn lease_clone_shares_state() {
    let lease = Lease::new(opts(None, Some(5)));
    let clone = lease.clone();
    lease.consume(3);
    assert_eq!(clone.remaining_ms(0), Some(2));
}
