use eba_rs::*;
use std::cell::RefCell;
use std::rc::Rc;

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

fn rec(seq: u64) -> Record {
    Record {
        v: RECORD_VERSION,
        envelope: mk("fact", Value::Null),
        topic: "fact".into(),
        payload: Value::Null,
        sv: 1,
        seq,
        at: 0,
        dedup_key: dedup_key("me", &seq.to_string()),
    }
}

#[test]
fn dedup_window_fifo_eviction() {
    let mut w = DedupWindow::new(2);
    assert!(w.accept("a"));
    assert!(!w.accept("a"));
    assert!(w.accept("b"));
    assert!(w.accept("c"));
    assert!(!w.has("a"));
    assert!(w.has("b"));
    assert!(w.has("c"));
}

#[test]
fn dedup_window_zero_capacity_never_retains() {
    let mut w = DedupWindow::new(0);
    assert!(w.accept("x"));
    assert!(!w.has("x"));
    assert!(w.accept("x"));
}

#[test]
fn dedup_key_length_prefixed_by_utf8_bytes() {
    assert_eq!(dedup_key("ab:c", "d"), "4:ab:c1:d");
    assert_eq!(dedup_key("中", "i"), "3:中1:i");
    assert_ne!(dedup_key("a:b", "c"), dedup_key("a", "b:c"));
}

#[test]
fn sequencer_increments_and_exhausts_at_max_safe() {
    let mut s = Sequencer::new(1);
    assert_eq!(s.last(), 0);
    assert_eq!(s.try_next_seq().unwrap(), 1);
    assert_eq!(s.try_next_seq().unwrap(), 2);
    assert_eq!(s.last(), 2);
    assert_eq!(s.current(), 3);

    const MAX_SAFE: u64 = (1u64 << 53) - 1;
    let mut near = Sequencer::new(MAX_SAFE);
    assert_eq!(near.try_next_seq().unwrap(), MAX_SAFE);
    assert!(matches!(
        near.try_next_seq(),
        Err(EbaError::SeqExhausted(_))
    ));
    assert_eq!(near.last(), MAX_SAFE);
    assert_eq!(near.current(), MAX_SAFE);
}

#[test]
fn record_ring_bounded_fifo() {
    let mut ring = RecordRing::new(3);
    assert_eq!(ring.capacity(), 3);
    assert_eq!(ring.pending(), 0);
    assert!(ring.push(rec(1)));
    assert!(ring.push(rec(2)));
    assert!(ring.push(rec(3)));
    assert!(!ring.push(rec(4)));
    assert_eq!(ring.pending(), 3);
    assert_eq!(ring.peek().unwrap().seq, 1);
    assert_eq!(ring.shift().unwrap().seq, 1);
    assert_eq!(ring.pending(), 2);
    let drained = ring.drain();
    assert_eq!(
        drained.iter().map(|r| r.seq).collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert_eq!(ring.pending(), 0);
    assert!(ring.peek().is_none());
    assert!(ring.shift().is_none());
}

#[derive(Default)]
struct SpyState {
    appends: Vec<u64>,
    durable: u64,
}

struct SpySink {
    state: Rc<RefCell<SpyState>>,
}

impl RecordSink for SpySink {
    fn append(&mut self, record: &Record) -> Result<(), EbaError> {
        self.state.borrow_mut().appends.push(record.seq);
        Ok(())
    }
    fn flush(&mut self, up_to: u64) -> Result<(), EbaError> {
        let mut s = self.state.borrow_mut();
        if up_to > s.durable {
            s.durable = up_to;
        }
        Ok(())
    }
    fn durable(&self) -> u64 {
        self.state.borrow().durable
    }
}

fn spy() -> (Rc<RefCell<SpyState>>, Box<dyn RecordSink>) {
    let state = Rc::new(RefCell::new(SpyState::default()));
    (state.clone(), Box::new(SpySink { state }))
}

#[test]
fn record_log_stages_drains_and_flushes() {
    let (state, sink) = spy();
    let mut log = RecordLog::new(sink, 8, 1);
    let env = mk("fact", Value::Null);
    assert!(log.record(&env, 0).is_some());
    assert_eq!(log.pending(), 1);
    assert_eq!(log.next_seq(), 2);
    assert_eq!(log.last_seq(), 1);

    assert_eq!(log.drain().unwrap(), 1);
    assert_eq!(log.pending(), 0);
    assert_eq!(state.borrow().appends, vec![1]);
    assert_eq!(log.durable(), 0);

    log.flush(1).unwrap();
    assert_eq!(log.durable(), 1);
    assert_eq!(state.borrow().durable, 1);
}

#[test]
fn record_log_ring_full_returns_none() {
    let (_, sink) = spy();
    let mut log = RecordLog::new(sink, 2, 1);
    assert!(log.record(&mk("fact", Value::Null), 0).is_some());
    assert!(log.record(&mk("fact", Value::Null), 0).is_some());
    assert!(log.record(&mk("fact", Value::Null), 0).is_none());
    assert_eq!(log.pending(), 2);
}

#[test]
fn record_log_settle_drains_and_advances_watermark() {
    let (state, sink) = spy();
    let mut log = RecordLog::new(sink, 8, 1);
    log.record(&mk("fact", Value::Null), 0);
    assert!(log.settle().unwrap());
    assert_eq!(log.durable(), 1);
    assert_eq!(state.borrow().appends, vec![1]);
    assert!(!log.settle().unwrap());
}

#[test]
fn dedup_sink_drops_repeat_dedup_key() {
    let (state, inner) = spy();
    let dedup = DedupSink::new(inner, 1024);
    let mut log = RecordLog::new(Box::new(dedup), 8, 1);
    let env = mk("fact", Value::Null);
    assert!(log.record(&env, 0).is_some());
    assert!(log.record(&env, 0).is_some());
    assert_eq!(log.drain().unwrap(), 2);
    assert_eq!(state.borrow().appends.len(), 1);
}

fn positive(p: &Value) -> Result<(), EbaError> {
    match p {
        Value::Int(n) if *n > 0 => Ok(()),
        _ => Err(EbaError::Other("must be a positive int".into())),
    }
}

#[test]
fn schema_registry_version_monotonic() {
    let mut reg = SchemaRegistry::new();
    assert_eq!(reg.version("x"), 1);
    reg.register("x", TopicSchema::new(2)).unwrap();
    assert_eq!(reg.version("x"), 2);
    assert!(reg.register("x", TopicSchema::new(2)).is_err());
    assert!(reg.register("x", TopicSchema::new(1)).is_err());
    reg.register("x", TopicSchema::new(3)).unwrap();
    assert_eq!(reg.version("x"), 3);
    assert_eq!(reg.size(), 1);
}

#[test]
fn schema_registry_check_validates_and_fails_closed() {
    let mut reg = SchemaRegistry::new();
    assert_eq!(reg.check("none", &Value::Null).unwrap(), 1);
    assert!(reg.migrate("none", Value::Null, 1).is_err());

    reg.register("x", TopicSchema::new(1).with_validator(positive))
        .unwrap();
    assert_eq!(reg.check("x", &Value::Int(5)).unwrap(), 1);
    assert!(reg.check("x", &Value::Int(-1)).is_err());
}
