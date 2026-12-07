use eba_rs::*;
use std::collections::BTreeMap;
use std::rc::Rc;

fn ev(topic: &str) -> Envelope {
    make_envelope(MakeEnvelope {
        topic: topic.into(),
        payload: Value::Null,
        from: "p".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .unwrap()
}

fn ev_id(id: &str, topic: &str) -> Envelope {
    make_envelope_with_id(
        MakeEnvelope {
            topic: topic.into(),
            payload: Value::Null,
            from: "p".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id(id),
    )
    .unwrap()
}

fn req(topic: &str) -> Envelope {
    make_envelope(MakeEnvelope {
        topic: topic.into(),
        payload: Value::Null,
        from: "p".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Request {
            reply_to: "r".into(),
        },
        cause: None,
        sv: 1,
    })
    .unwrap()
}

#[test]
fn publish_without_route_is_a_retryable_miss() {
    let bus = Bus::new();
    assert!(!bus.publish(&ev("nobody.listens")).unwrap());
}

#[test]
fn event_fans_out_to_all_subscribers() {
    let bus = Bus::new();
    let a = Inbox::new(8);
    let b = Inbox::new(8);
    bus.subscribe("a", parse_pattern("fan").unwrap(), a.clone());
    bus.subscribe("b", parse_pattern("fan").unwrap(), b.clone());
    assert!(bus.publish(&ev("fan")).unwrap());
    assert_eq!(a.remaining(), 7);
    assert_eq!(b.remaining(), 7);
}

#[test]
fn pattern_routing_delivers_iff_the_pattern_matches() {
    let cases = [
        ("a.b", "a.b", true),
        ("a.b", "a.b.c", false),
        ("a.*", "a.x", true),
        ("a.*", "a.x.y", false),
        ("a.**", "a", true),
        ("a.**", "a.x.y.z", true),
        ("*", "a", true),
        ("*", "a.b", false),
        ("**", "a.b.c", true),
        ("a.*.c", "a.b.c", false),
    ];
    for (pattern, topic, expected) in cases {
        let bus = Bus::new();
        let inbox = Inbox::new(8);
        bus.subscribe("s", parse_pattern(pattern).unwrap(), inbox.clone());
        bus.publish(&ev(topic)).unwrap();
        assert_eq!(inbox.remaining() < 8, expected, "{pattern} ↔ {topic}");
    }
}

#[test]
fn request_route_must_be_unambiguous() {
    let bus = Bus::new();
    bus.subscribe("a", parse_pattern("q").unwrap(), Inbox::new(8));
    bus.subscribe("b", parse_pattern("q").unwrap(), Inbox::new(8));
    assert!(matches!(
        bus.publish(&req("q")),
        Err(EbaError::AmbiguousRoute(_))
    ));
}

#[test]
fn full_inbox_rejects_publish_and_tell_reports_drop() {
    let bus = Bus::new();
    let full = Inbox::new(1);
    bus.subscribe("f", parse_pattern("f").unwrap(), full.clone());
    assert!(bus.publish(&ev_id("f1", "f")).unwrap());
    assert!(matches!(
        bus.publish(&ev_id("f2", "f")),
        Err(EbaError::MailboxFull(_))
    ));
    assert_eq!(bus.tell(&ev_id("f3", "f")).unwrap(), 1);
}

#[test]
fn trust_policy_rejects_untrusted_sender() {
    let bus = Bus::new();
    bus.subscribe("t", parse_pattern("t").unwrap(), Inbox::new(8));
    bus.set_trust_policy(Some(TrustPolicy::new(Box::new(|from| from == "trusted"))));

    let bad = make_envelope(MakeEnvelope {
        topic: "t".into(),
        payload: Value::Null,
        from: "evil".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert!(bus.publish(&bad).is_err());
    assert!(bus.tell(&bad).is_err());

    let good = make_envelope(MakeEnvelope {
        topic: "t".into(),
        payload: Value::Null,
        from: "trusted".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert!(bus.publish(&good).unwrap());

    bus.set_trust_policy(None);
    let again = make_envelope_with_id(
        MakeEnvelope {
            topic: "t".into(),
            payload: Value::Null,
            from: "evil".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id("t3"),
    )
    .unwrap();
    assert!(bus.publish(&again).unwrap());
}

#[test]
fn dedup_second_publish_of_same_key_is_a_miss() {
    let bus = Bus::new();
    let inbox = Inbox::new(8);
    bus.subscribe("d", parse_pattern("d").unwrap(), inbox.clone());
    let e = ev_id("same", "d");
    assert!(bus.publish(&e).unwrap());
    assert!(!bus.publish(&e).unwrap());
    assert_eq!(inbox.remaining(), 7);
    assert!(bus.publish(&ev_id("other", "d")).unwrap());
    assert_eq!(inbox.remaining(), 6);
}

#[test]
fn unsubscribe_stops_routing() {
    let bus = Bus::new();
    let inbox = Inbox::new(8);
    bus.subscribe("s", parse_pattern("s").unwrap(), inbox.clone());
    assert!(bus.publish(&ev("s")).unwrap());
    bus.unsubscribe("s");
    assert!(!bus.publish(&ev_id("s2", "s")).unwrap());
}

#[test]
fn tell_fans_out_and_reports_zero_drop_when_ready() {
    let bus = Bus::new();
    let a = Inbox::new(8);
    let b = Inbox::new(8);
    bus.subscribe("a", parse_pattern("t").unwrap(), a.clone());
    bus.subscribe("b", parse_pattern("t").unwrap(), b.clone());
    assert_eq!(bus.tell(&ev("t")).unwrap(), 0);
    assert_eq!(a.remaining(), 7);
    assert_eq!(b.remaining(), 7);
}

#[test]
fn subscriber_receives_published_envelope() {
    let bus = Bus::new();
    let inbox = Inbox::new(8);
    let rx = inbox.receiver();
    bus.subscribe("r", parse_pattern("r").unwrap(), inbox.clone());
    assert!(bus.publish(&ev_id("r1", "r")).unwrap());
    let letter = rx.try_recv().expect("delivered");
    assert_eq!(letter.header.id, "r1");
    assert_eq!(letter.header.topic, "r");
    assert!(rx.try_recv().is_none());
}

fn bump(p: Value, _from: u32) -> Result<Value, EbaError> {
    match p {
        Value::Map(mut m) => {
            let n = match m.get("n") {
                Some(Value::Int(v)) => *v,
                _ => 0,
            };
            m.insert("n".into(), Value::Int(n + 1));
            Ok(Value::Map(m))
        }
        other => Err(EbaError::Other(format!("expected map, got {other:?}"))),
    }
}

#[test]
fn bus_ingress_migrates_older_payloads() {
    let mut schemas = SchemaRegistry::new();
    schemas
        .register("m", TopicSchema::new(2).with_migrator(1, bump))
        .unwrap();
    let bus = Bus::with_schemas(Some(Rc::new(schemas)));
    let inbox = Inbox::new(8);
    let rx = inbox.receiver();
    bus.subscribe("sink", parse_pattern("m").unwrap(), inbox);

    let mut payload = BTreeMap::new();
    payload.insert("n".into(), Value::Int(1));
    let letter = make_envelope_with_id(
        MakeEnvelope {
            topic: "m".into(),
            payload: Value::Map(payload),
            from: "p".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id("m1"),
    )
    .unwrap();
    assert!(bus.publish(&letter).unwrap());

    let delivered = rx.try_recv().expect("delivered");
    assert_eq!(delivered.header.sv, 2, "ingress 应迁移到当前版本");
    let mut expected = BTreeMap::new();
    expected.insert("n".into(), Value::Int(2));
    assert_eq!(
        delivered.payload,
        Value::Map(expected),
        "载荷应经迁移器变换"
    );
}
