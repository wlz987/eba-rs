use eba_rs::*;

#[test]
fn every_error_displays_as_name_colon_message() {
    let errors = vec![
        EbaError::Bus("x".into()),
        EbaError::MailboxFull("x".into()),
        EbaError::InvalidTopic("x".into()),
        EbaError::EnvelopeBuild("x".into()),
        EbaError::InvalidCapability("x".into()),
        EbaError::AmbiguousRoute("x".into()),
        EbaError::Backpressure("x".into()),
        EbaError::Delivery("x".into()),
        EbaError::MailboxBusy("x".into()),
        EbaError::LeasePending("x".into()),
        EbaError::UnreadableResult("x".into()),
        EbaError::Wake("x".into()),
        EbaError::Clock("x".into()),
        EbaError::RecordSink("x".into()),
        EbaError::SeqExhausted("x".into()),
        EbaError::Closed("x".into()),
        EbaError::Reentrant("x".into()),
        EbaError::Other("x".into()),
        EbaError::Pool(PoolError::PoolClosedError),
    ];
    for e in errors {
        assert!(
            e.to_string().contains(':'),
            "Display 应为 Name: message 结构"
        );
    }
}

#[test]
fn pool_error_class_name_is_stable() {
    assert_eq!(PoolError::PoolClosedError.class_name(), "PoolClosedError");
    assert_eq!(
        PoolError::PoolQueueFullError.class_name(),
        "PoolQueueFullError"
    );
    assert_eq!(PoolError::PoolAbortedError.class_name(), "PoolAbortedError");
}

#[test]
fn error_predicates_classify() {
    assert!(EbaError::MailboxFull("x".into()).is_mailbox_full());
    assert!(EbaError::AmbiguousRoute("x".into()).is_ambiguous_route());
    assert!(EbaError::Clock("x".into()).is_clock());
    assert!(EbaError::RecordSink("x".into()).is_record_sink());
    assert!(EbaError::Backpressure("x".into()).is_backpressure());
    assert!(EbaError::MailboxBusy("x".into()).is_backpressure());
    assert!(EbaError::MailboxFull("x".into()).is_backpressure());
    assert!(EbaError::Backpressure("x".into()).is_backpressure_exact());
    assert!(!EbaError::MailboxBusy("x".into()).is_backpressure_exact());
    assert!(!EbaError::MailboxFull("x".into()).is_backpressure_exact());
    assert!(EbaError::Bus("x".into()).is_bus_family());
    assert!(EbaError::InvalidTopic("x".into()).is_bus_family());
    assert!(!EbaError::Clock("x".into()).is_bus_family());
    assert!(EbaError::Delivery("x".into()).is_delivery_family());
    assert!(EbaError::MailboxBusy("x".into()).is_delivery_family());
    assert!(!EbaError::Bus("x".into()).is_delivery_family());
}
