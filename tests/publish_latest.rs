use eba_rs::*;

fn event(id: &str, topic: &str, payload: Value) -> Envelope {
    make_envelope_with_id(
        MakeEnvelope {
            topic: topic.into(),
            payload,
            from: "src".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id(id),
    )
    .unwrap()
}

#[test]
fn publish_latest_refuses_non_events_before_routing() {
    let bus = Bus::new();
    let inbox = Inbox::new(4);
    bus.subscribe("a", parse_pattern("work").unwrap(), inbox.clone());
    let request = make_envelope(MakeEnvelope {
        topic: "work".into(),
        payload: Value::Null,
        from: "src".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Request {
            reply_to: "reply.src".into(),
        },
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert!(matches!(
        bus.publish_latest(&request),
        Err(EbaError::EnvelopeBuild(_))
    ));
    assert_eq!(inbox.remaining(), 4);
}

#[test]
fn publish_latest_coalesces_same_topic_to_latest() {
    let bus = Bus::new();
    let inbox = Inbox::new(64);
    let rx = inbox.receiver();
    bus.subscribe("sink", parse_pattern("event.tick").unwrap(), inbox.clone());
    for i in 0..10 {
        assert!(bus
            .publish_latest(&event(&format!("e{i}"), "event.tick", Value::Int(i)))
            .unwrap());
    }
    assert!(rx.borrow());
    let mut n = 0;
    let mut last = None;
    while let Some(env) = rx.try_recv() {
        n += 1;
        last = Some(env.payload.clone());
    }
    rx.unborrow();
    assert_eq!(n, 1, "10 次同 topic 后队列应仅 1 条");
    assert_eq!(last, Some(Value::Int(9)), "保留的应是最新一条");
}

#[test]
fn publish_latest_keeps_distinct_topics() {
    let bus = Bus::new();
    let inbox = Inbox::new(64);
    let rx = inbox.receiver();
    bus.subscribe("sink", parse_pattern("event.*").unwrap(), inbox.clone());
    for topic in ["event.tick", "event.blk", "event.net"] {
        assert!(bus
            .publish_latest(&event(topic, topic, Value::Null))
            .unwrap());
    }
    assert!(rx.borrow());
    let mut n = 0;
    while rx.try_recv().is_some() {
        n += 1;
    }
    rx.unborrow();
    assert_eq!(n, 3, "异 topic 各自保留");
}

#[test]
fn publish_latest_without_route_is_a_miss() {
    let bus = Bus::new();
    assert!(!bus
        .publish_latest(&event("e1", "nobody", Value::Null))
        .unwrap());
}
