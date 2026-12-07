use eba_rs::*;

fn note(id: &str) -> Envelope {
    make_envelope_with_id(
        MakeEnvelope {
            topic: "result.topic".into(),
            payload: Value::Null,
            from: "worker".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id(id),
    )
    .unwrap()
}

fn full_setup() -> (Bus, Inbox, Receiver) {
    let bus = Bus::new();
    let inbox = Inbox::new(1);
    let rx = inbox.receiver();
    bus.subscribe(
        "sink",
        parse_pattern("result.topic").unwrap(),
        inbox.clone(),
    );
    bus.publish(&note("seed")).unwrap();
    (bus, inbox, rx)
}

#[test]
fn mailbox_publishes_directly_when_room() {
    let bus = Bus::new();
    let inbox = Inbox::new(4);
    let rx = inbox.receiver();
    bus.subscribe(
        "sink",
        parse_pattern("result.topic").unwrap(),
        inbox.clone(),
    );
    let mut mb = Mailbox::new(3);
    assert!(mb.send(&bus, note("direct")).unwrap());
    assert_eq!(mb.len(), 0);
    assert_eq!(rx.try_recv().unwrap().header.id, "direct");
}

#[test]
fn mailbox_parks_when_full_and_busy_at_limit() {
    let (bus, _inbox, _rx) = full_setup();
    let mut mb = Mailbox::new(3);
    assert!(mb.send(&bus, note("a")).unwrap());
    assert!(mb.send(&bus, note("b")).unwrap());
    assert!(mb.send(&bus, note("c")).unwrap());
    assert_eq!(mb.len(), 3);
    assert!(matches!(
        mb.send(&bus, note("d")),
        Err(EbaError::MailboxBusy(_))
    ));
    assert_eq!(mb.len(), 3);
}

#[test]
fn mailbox_bury_removes_only_head() {
    let (bus, _inbox, _rx) = full_setup();
    let mut mb = Mailbox::new(3);
    mb.send(&bus, note("a")).unwrap();
    mb.send(&bus, note("b")).unwrap();
    mb.send(&bus, note("c")).unwrap();
    assert_eq!(mb.len(), 3);
    assert!(mb.bury(&note("a")).is_some());
    assert_eq!(mb.len(), 2);
    assert!(mb.bury(&note("c")).is_none());
    assert_eq!(mb.len(), 2);
    assert!(mb.bury(&note("b")).is_some());
    assert_eq!(mb.len(), 1);
}

#[test]
fn mailbox_flush_one_idle_when_no_parked() {
    let bus = Bus::new();
    let mut mb = Mailbox::new(4);
    let (step, letter) = mb.flush_one(&bus);
    assert_eq!(step, Step::Idle);
    assert!(letter.is_none());
}

#[test]
fn mailbox_flush_one_checked_when_full_then_advanced_when_freed() {
    let (bus, _inbox, rx) = full_setup();
    let mut mb = Mailbox::new(4);
    mb.send(&bus, note("p1")).unwrap();
    assert_eq!(mb.len(), 1);
    let (step, letter) = mb.flush_one(&bus);
    assert_eq!(step, Step::Checked);
    assert!(letter.is_none());
    assert_eq!(mb.len(), 1);
    rx.try_recv();
    let (step, letter) = mb.flush_one(&bus);
    assert_eq!(step, Step::Advanced);
    assert_eq!(letter.unwrap().header.id, "p1");
    assert_eq!(mb.len(), 0);
}

#[test]
fn mailbox_drain_takes_all_parked() {
    let (bus, _inbox, _rx) = full_setup();
    let mut mb = Mailbox::new(4);
    mb.send(&bus, note("a")).unwrap();
    mb.send(&bus, note("b")).unwrap();
    assert_eq!(mb.len(), 2);
    let drained = mb.drain();
    assert_eq!(drained.len(), 2);
    assert_eq!(mb.len(), 0);
    assert!(mb.is_empty());
    let (step, letter) = mb.flush_one(&bus);
    assert_eq!(step, Step::Idle);
    assert!(letter.is_none());
}

#[test]
fn mailbox_room_and_empty_flags() {
    let mut mb = Mailbox::new(2);
    assert!(mb.is_empty());
    assert!(mb.has_room());
    let (bus, _inbox, _rx) = full_setup();
    mb.send(&bus, note("a")).unwrap();
    mb.send(&bus, note("b")).unwrap();
    assert!(!mb.has_room());
    assert!(!mb.is_empty());
}

#[test]
fn mailbox_rearm_and_bury_keep_len_consistent() {
    let (bus, _inbox, _rx) = full_setup();
    let mut mb = Mailbox::new(3);
    mb.send(&bus, note("a")).unwrap();
    mb.send(&bus, note("b")).unwrap();
    mb.rearm(&note("a"));
    mb.rearm(&note("b"));
    assert_eq!(mb.len(), 2);
    mb.bury(&note("a"));
    assert_eq!(mb.len(), 1);
}
