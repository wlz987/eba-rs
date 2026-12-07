use eba_rs::*;

fn mk(topic: &str, payload: Value) -> Envelope {
    make_envelope(MakeEnvelope {
        topic: topic.into(),
        payload,
        from: "me".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .expect("valid topic")
}

#[test]
fn make_envelope_defaults() {
    let g = SeqIdGen::new();
    let e = make_envelope(MakeEnvelope {
        topic: "a.b".into(),
        payload: Value::Null,
        from: "me".into(),
        id_gen: &g,
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert_eq!(e.header.topic, "a.b");
    assert_eq!(e.header.from, "me");
    assert_eq!(e.header.sv, 1);
    assert_eq!(e.header.address.kind(), "event");
    assert_eq!(e.header.cause, Some(e.header.id.clone()));
    assert_eq!(e.header.bytes, 0);
    assert_eq!(e.header.id, "00000000000000000000000000000001");
}

#[test]
fn make_envelope_explicit_overrides() {
    let e = make_envelope(MakeEnvelope {
        topic: "q".into(),
        payload: Value::Null,
        from: "a".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Request {
            reply_to: "reply.q".into(),
        },
        cause: Some(envelope_id("cause-x")),
        sv: 3,
    })
    .unwrap();
    assert_eq!(e.header.address.kind(), "request");
    assert_eq!(e.header.sv, 3);
    assert_eq!(e.header.cause, Some(envelope_id("cause-x")));
}

#[test]
fn make_envelope_with_id_uses_explicit_id() {
    let e = make_envelope_with_id(
        MakeEnvelope {
            topic: "t".into(),
            payload: Value::Null,
            from: "a".into(),
            id_gen: &SeqIdGen::new(),
            address: Address::Event,
            cause: None,
            sv: 1,
        },
        envelope_id("fixed"),
    )
    .unwrap();
    assert_eq!(e.header.id, "fixed");
    assert_eq!(e.header.cause, Some(envelope_id("fixed")));
}

#[test]
fn address_kinds_and_correlation() {
    assert_eq!(Address::Event.kind(), "event");
    assert_eq!(Address::Diagnostic.kind(), "diagnostic");
    assert_eq!(
        Address::Request {
            reply_to: "r".into()
        }
        .kind(),
        "request"
    );
    assert_eq!(
        Address::Result {
            correlation_id: envelope_id("c")
        }
        .kind(),
        "result"
    );

    let e = make_envelope(MakeEnvelope {
        topic: "q.r".into(),
        payload: Value::Null,
        from: "a".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Result {
            correlation_id: envelope_id("corr"),
        },
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert_eq!(e.correlation_id(), Some(&envelope_id("corr")));
    assert_eq!(mk("t", Value::Null).correlation_id(), None);
}

#[test]
fn builders_produce_independent_envelopes() {
    let base = mk("t", Value::Null);
    assert_eq!(base.header.bytes, 0);
    assert_eq!(base.header.sv, 1);
    assert_eq!(base.payload, Value::Null);

    let with_bytes = base.clone().with_payload_bytes(65536);
    assert_eq!(with_bytes.header.bytes, 65536);
    assert_eq!(base.header.bytes, 0);

    let with_sv = base.clone().with_schema_version(2);
    assert_eq!(with_sv.header.sv, 2);
    assert_eq!(base.header.sv, 1);

    let with_payload = base.clone().with_payload(Value::Bool(true));
    assert_eq!(with_payload.payload, Value::Bool(true));
    assert_eq!(base.payload, Value::Null);
}

#[test]
fn is_sealed_reflects_construction() {
    let e = mk("t", Value::Null);
    assert!(e.is_sealed());
    assert!(is_sealed(&e));
}

#[test]
fn check_trust_enforces_policy() {
    let e = mk("t", Value::Null);
    let allow = TrustPolicy::new(Box::new(|from| from == "me"));
    assert!(e.check_trust(&allow).is_ok());

    let other = make_envelope(MakeEnvelope {
        topic: "t".into(),
        payload: Value::Null,
        from: "stranger".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    })
    .unwrap();
    assert!(other.check_trust(&allow).is_err());
}

#[test]
fn result_payload_helpers() {
    let ok = ok_payload(Value::Bool(true));
    assert!(is_result_ok(&ok));
    assert!(!is_result_err(&ok));
    assert!(has_result_shape(&ok));
    assert_eq!(result_value(&ok), Some(&Value::Bool(true)));

    let err = err_payload("boom");
    assert!(is_result_err(&err));
    assert!(!is_result_ok(&err));
    assert_eq!(result_error(&err), Some("boom"));

    let coded = err_payload_code("nope", Some(42));
    assert_eq!(result_error(&coded), Some("nope"));

    assert!(!has_result_shape(&Value::Null));
    assert!(!is_result_ok(&Value::Null));
}

#[test]
fn topic_is_hard_validated_at_construction() {
    assert!(validate_topic("a.b").is_ok());
    assert!(validate_topic("a").is_ok());
    assert!(validate_topic("a_1.b2").is_ok());
    assert!(validate_topic("").is_err());
    assert!(validate_topic("A.b").is_err());
    assert!(validate_topic("a.B").is_err());

    let r = make_envelope(MakeEnvelope {
        topic: String::new(),
        payload: Value::Null,
        from: "a".into(),
        id_gen: &SeqIdGen::new(),
        address: Address::Event,
        cause: None,
        sv: 1,
    });
    assert!(matches!(r, Err(EbaError::InvalidTopic(_))));
}

#[test]
fn seq_id_gen_issues_32_hex_and_exhausts_at_2_pow_53() {
    let g = SeqIdGen::new();
    assert_eq!(g.next(), "00000000000000000000000000000001");
    assert_eq!(g.next(), "00000000000000000000000000000002");

    let near = SeqIdGen::with_start(1u64 << 53);
    assert!(near.try_next().is_ok());
    assert!(matches!(near.try_next(), Err(EbaError::SeqExhausted(_))));

    let exhausted = SeqIdGen::with_start(1u64 << 53);
    let _ = exhausted.try_next();
    let r = make_envelope(MakeEnvelope {
        topic: "t".into(),
        payload: Value::Null,
        from: "a".into(),
        id_gen: &exhausted,
        address: Address::Event,
        cause: None,
        sv: 1,
    });
    assert!(matches!(r, Err(EbaError::SeqExhausted(_))));
}

#[cfg(feature = "std")]
#[test]
fn uuid_id_gen_is_32_hex_and_unique() {
    let g = UuidIdGen::new();
    let a = g.next();
    let b = g.next();
    assert_eq!(a.len(), 32);
    assert_ne!(a, b);
    assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
}
