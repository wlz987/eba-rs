use eba_rs::*;
use std::cell::Cell;
use std::rc::Rc;

#[test]
fn safe_deadline_rejects_beyond_safe_integer() {
    assert_eq!(safe_deadline(0).unwrap(), 0);
    assert_eq!(safe_deadline(10).unwrap(), 10);
    let max_safe = (1u64 << 53) - 1;
    assert_eq!(safe_deadline(max_safe).unwrap(), max_safe);
    assert!(matches!(
        safe_deadline(max_safe + 1),
        Err(EbaError::Clock(_))
    ));
    assert!(matches!(safe_deadline(u64::MAX), Err(EbaError::Clock(_))));
}

#[test]
fn max_timer_delay_is_2_pow_31_minus_1() {
    assert_eq!(MAX_TIMER_DELAY_MS, 2_147_483_647);
    assert_eq!(MAX_TIMER_DELAY_MS, 2u64.pow(31) - 1);
}

#[test]
fn pin_clock_is_fixed() {
    let c = pin_clock(42);
    assert_eq!(c.now_ms(), 42);
    assert_eq!(c.now_ms(), 42);
}

#[test]
fn manual_clock_advances() {
    let c = ManualClock::new(100);
    assert_eq!(c.now_ms(), 100);
    c.advance(50);
    assert_eq!(c.now_ms(), 150);
    c.advance(0);
    assert_eq!(c.now_ms(), 150);
}

#[test]
fn monotonic_clock_is_non_decreasing() {
    let c = MonotonicClock::new();
    let first = c.now_ms();
    let second = c.now_ms();
    assert!(second >= first);
}

#[test]
fn schedule_stores_observed_state() {
    let s = Schedule::new(false, Some(10), false, Some(5));
    assert!(!s.ready);
    assert_eq!(s.next_deadline_ms, Some(10));
    assert!(!s.is_quiescent);
    assert_eq!(s.now_ms, Some(5));

    let ready = Schedule::new(true, None, true, Some(0));
    assert!(ready.ready);
    assert!(ready.is_quiescent);
    assert_eq!(ready.next_deadline_ms, None);
}

#[test]
fn deadlines_heap_orders_by_deadline() {
    let mut d: Deadlines<String> = Deadlines::new();
    assert!(d.is_empty());
    d.add("x".into(), 7).unwrap();
    d.add("y".into(), 2).unwrap();
    d.add("z".into(), 5).unwrap();
    assert_eq!(d.next_ms(), Some(2));
    assert_eq!(d.at(&"y".into()), Some(2));
    assert_eq!(d.at(&"x".into()), Some(7));
    assert_eq!(d.peek_due(1), None);
    assert_eq!(d.peek_due(2), Some("y".into()));
    assert_eq!(d.peek_due(5), Some("y".into()));
}

#[test]
fn deadlines_remove_and_duplicate() {
    let mut d: Deadlines<String> = Deadlines::new();
    d.add("a".into(), 1).unwrap();
    d.add("b".into(), 2).unwrap();
    d.add("c".into(), 3).unwrap();
    d.remove(&"b".into());
    assert_eq!(d.next_ms(), Some(1));
    assert_eq!(d.at(&"b".into()), None);
    d.remove(&"ghost".into());
    assert!(d.add("a".into(), 9).is_err());
    d.remove(&"a".into());
    d.remove(&"c".into());
    assert!(d.is_empty());
    assert_eq!(d.next_ms(), None);
}

#[test]
fn wake_ticket_one_shot_latch() {
    let t = WakeTicket::new();
    assert!(!t.consume());
    t.fire();
    assert!(t.consume());
    assert!(!t.consume());
}

#[test]
fn wake_ticket_arm_registers_and_fire_triggers() {
    let t = WakeTicket::new();
    let called = Rc::new(Cell::new(0));
    let c = called.clone();
    let waiter: Rc<dyn Fn()> = Rc::new(move || c.set(c.get() + 1));
    t.arm(waiter.clone());
    assert_eq!(called.get(), 0);
    t.fire();
    assert_eq!(called.get(), 1);
}

#[test]
fn wake_ticket_arm_after_fire_calls_immediately() {
    let t = WakeTicket::new();
    t.fire();
    let called = Rc::new(Cell::new(0));
    let c = called.clone();
    t.arm(Rc::new(move || c.set(c.get() + 1)));
    assert_eq!(called.get(), 1);
}

#[test]
fn wake_ticket_disarm_clears_waiter() {
    let t = WakeTicket::new();
    let called = Rc::new(Cell::new(0));
    let c = called.clone();
    let waiter: Rc<dyn Fn()> = Rc::new(move || c.set(c.get() + 1));
    t.arm(waiter.clone());
    t.disarm(&waiter);
    t.fire();
    assert_eq!(called.get(), 0);
}

#[test]
fn wake_one_shot_flag() {
    let w = Wake::new();
    assert!(!w.consume());
    w.fire();
    assert!(w.consume());
    assert!(!w.consume());
}
