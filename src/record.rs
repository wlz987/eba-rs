use crate::envelope::Envelope;
use crate::errors::{EbaError, Result};
use crate::prelude::*;
use crate::value::Value;
pub const RECORD_VERSION: u32 = 1;
#[derive(Clone, Debug)]
pub struct Record {
    pub v: u32,
    pub envelope: Envelope,
    pub topic: String,
    pub payload: Value,
    pub sv: u32,
    pub seq: u64,
    pub at: u64,
    pub dedup_key: String,
}
pub trait RecordSink {
    fn append(&mut self, record: &Record) -> Result<()>;
    fn flush(&mut self, up_to: u64) -> Result<()>;
    fn is_terminal_flush_error(&self, _error: &EbaError) -> bool {
        false
    }
    fn gap(&mut self, _from: u64, _to: u64) {}
    fn durable(&self) -> u64 {
        0
    }
    fn checkpoint(&mut self, seq: u64) -> Result<u64> {
        Ok(seq)
    }
}
pub const MAX_SAFE_SEQ: u64 = (1u64 << 53) - 1;
pub struct Sequencer {
    next: Option<u64>,
    last: u64,
}
impl Sequencer {
    pub fn new(start: u64) -> Self {
        Self {
            next: Some(start),
            last: 0,
        }
    }
    pub fn try_next_seq(&mut self) -> Result<u64> {
        let n = self
            .next
            .ok_or(EbaError::SeqExhausted("seq exhausted".into()))?;
        self.next = if n == MAX_SAFE_SEQ { None } else { Some(n + 1) };
        self.last = n;
        Ok(n)
    }
    pub fn next_seq(&mut self) -> u64 {
        self.try_next_seq().expect("seq exhausted")
    }
    pub fn last(&self) -> u64 {
        self.last
    }
    pub fn current(&self) -> u64 {
        self.next.unwrap_or(self.last)
    }
}
pub struct RecordRing {
    cap: usize,
    items: VecDeque<Record>,
}
impl RecordRing {
    pub fn new(capacity: usize) -> Self {
        Self {
            cap: capacity,
            items: VecDeque::new(),
        }
    }
    pub fn capacity(&self) -> usize {
        self.cap
    }
    pub fn pending(&self) -> usize {
        self.items.len()
    }
    pub fn push(&mut self, record: Record) -> bool {
        if self.items.len() >= self.cap {
            return false;
        }
        self.items.push_back(record);
        true
    }
    pub fn drain(&mut self) -> Vec<Record> {
        self.items.drain(..).collect()
    }
    pub fn peek(&self) -> Option<&Record> {
        self.items.front()
    }
    pub fn shift(&mut self) -> Option<Record> {
        self.items.pop_front()
    }
}
pub struct DedupWindow {
    seen: BTreeSet<String>,
    order: VecDeque<String>,
    capacity: usize,
}
impl DedupWindow {
    pub fn new(capacity: usize) -> Self {
        Self {
            seen: BTreeSet::new(),
            order: VecDeque::new(),
            capacity,
        }
    }
    pub fn has(&self, key: &str) -> bool {
        self.seen.contains(key)
    }
    pub fn accept(&mut self, key: impl Into<String>) -> bool {
        let key = key.into();
        if self.seen.contains(&key) {
            return false;
        }
        self.seen.insert(key.clone());
        self.order.push_back(key);
        while self.seen.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.seen.remove(&old);
            } else {
                break;
            }
        }
        true
    }
}
pub fn dedup_key(from: &str, id: &str) -> String {
    let mut out = String::with_capacity(from.len() + id.len() + 16);
    out.push_str(&from.len().to_string());
    out.push(':');
    out.push_str(from);
    out.push_str(&id.len().to_string());
    out.push(':');
    out.push_str(id);
    out
}
pub struct MemorySink {
    log: Vec<Record>,
    flushed: u64,
}
impl MemorySink {
    pub fn new() -> Self {
        Self {
            log: Vec::new(),
            flushed: 0,
        }
    }
    pub fn durable(&self) -> u64 {
        self.flushed
    }
    pub fn len(&self) -> usize {
        self.log.len()
    }
    pub fn is_empty(&self) -> bool {
        self.log.is_empty()
    }
    pub fn records(&self) -> Vec<Record> {
        self.log.clone()
    }
}
impl Default for MemorySink {
    fn default() -> Self {
        Self::new()
    }
}
impl RecordSink for MemorySink {
    fn append(&mut self, record: &Record) -> Result<()> {
        let last = self.log.last().map(|r| r.seq).unwrap_or(self.flushed);
        if record.seq <= last {
            return Err(EbaError::RecordSink(format!(
                "record out of order: {} <= {}",
                record.seq, last
            )));
        }
        self.log.push(record.clone());
        Ok(())
    }
    fn flush(&mut self, up_to: u64) -> Result<()> {
        let last = self.log.last().map(|r| r.seq).unwrap_or(0);
        let appended = core::cmp::max(last, self.flushed);
        if up_to > appended {
            return Err(EbaError::RecordSink(format!(
                "flush beyond appended: {} > {}",
                up_to, appended
            )));
        }
        if up_to > self.flushed {
            self.flushed = up_to;
        }
        Ok(())
    }
    fn durable(&self) -> u64 {
        self.flushed
    }
    fn checkpoint(&mut self, seq: u64) -> Result<u64> {
        if seq > self.flushed {
            return Err(crate::errors::EbaError::RecordSink(format!(
                "checkpoint before flush: {} > {}",
                seq, self.flushed
            )));
        }
        self.log.retain(|r| r.seq > seq);
        Ok(seq)
    }
}
pub struct RecordLog {
    sink: Box<dyn RecordSink>,
    ring: RecordRing,
    seq: Sequencer,
    start: u64,
    gap_reported: bool,
    terminal_flush_error: Option<EbaError>,
}
impl RecordLog {
    pub fn new(sink: Box<dyn RecordSink>, capacity: usize, start: u64) -> Self {
        Self {
            sink,
            ring: RecordRing::new(capacity),
            seq: Sequencer::new(start),
            start,
            gap_reported: false,
            terminal_flush_error: None,
        }
    }
    pub fn pending(&self) -> usize {
        self.ring.pending()
    }
    pub fn next_seq(&self) -> u64 {
        self.seq.current()
    }
    pub fn last_seq(&self) -> u64 {
        self.seq.last()
    }
    pub fn durable(&self) -> u64 {
        self.sink.durable()
    }
    pub fn barrier(&mut self, up_to: u64) -> Result<()> {
        if up_to > self.last_seq() {
            return Err(EbaError::Other(format!(
                "barrier target beyond recorded seq: {} > {}",
                up_to,
                self.last_seq()
            )));
        }
        self.drain()?;
        if up_to > self.durable() {
            return Err(EbaError::Other(format!(
                "barrier target not durable: {} > {}",
                up_to,
                self.durable()
            )));
        }
        Ok(())
    }
    pub fn record(&mut self, envelope: &Envelope, at: u64) -> Option<Record> {
        self.record_checked(envelope, at).ok().flatten()
    }
    pub fn record_checked(&mut self, envelope: &Envelope, at: u64) -> Result<Option<Record>> {
        if let Some(error) = &self.terminal_flush_error {
            return Err(error.clone());
        }
        if !self.gap_reported {
            self.gap_reported = true;
            if self.start > 1 {
                self.sink.gap(1, self.start);
            }
        }
        if self.ring.pending() == self.ring.capacity() {
            return Ok(None);
        }
        let seq = self.seq.try_next_seq()?;
        let key = dedup_key(&envelope.header.from, &envelope.header.id);
        let record = Record {
            v: RECORD_VERSION,
            envelope: envelope.clone(),
            topic: envelope.header.topic.clone(),
            payload: envelope.payload.clone(),
            sv: envelope.header.sv,
            seq,
            at,
            dedup_key: key,
        };
        self.ring.push(record.clone());
        Ok(Some(record))
    }
    pub fn drain(&mut self) -> Result<usize> {
        let mut n = 0;
        while let Some(record) = self.ring.peek().cloned() {
            self.sink.append(&record)?;
            self.ring.shift();
            n += 1;
        }
        Ok(n)
    }
    pub fn terminal_flush_error(&self) -> Option<&EbaError> {
        self.terminal_flush_error.as_ref()
    }
    pub fn flush(&mut self, target: u64) -> Result<()> {
        if let Some(ref err) = self.terminal_flush_error {
            return Err(err.clone());
        }
        match self.sink.flush(target) {
            Ok(()) => Ok(()),
            Err(e) => {
                if self.sink.is_terminal_flush_error(&e) {
                    self.terminal_flush_error = Some(e.clone());
                }
                Err(e)
            }
        }
    }
    pub fn settle(&mut self) -> Result<bool> {
        if let Some(ref err) = self.terminal_flush_error {
            return Err(err.clone());
        }
        let target = self.last_seq();
        let durable = self.durable();
        if self.pending() == 0 && target <= durable {
            return Ok(false);
        }
        self.drain()?;
        if target > self.durable() {
            self.flush(target)?;
            return Ok(true);
        }
        Ok(false)
    }
    pub fn checkpoint(&mut self, seq: u64) -> Result<u64> {
        self.sink.checkpoint(seq)
    }
}
pub struct DedupSink {
    inner: Box<dyn RecordSink>,
    seen: DedupWindow,
}
impl DedupSink {
    pub fn new(inner: Box<dyn RecordSink>, capacity: usize) -> Self {
        Self {
            inner,
            seen: DedupWindow::new(capacity),
        }
    }
    pub fn inner(&self) -> &dyn RecordSink {
        self.inner.as_ref()
    }
}
impl RecordSink for DedupSink {
    fn gap(&mut self, from: u64, to: u64) {
        self.inner.gap(from, to);
    }
    fn append(&mut self, record: &Record) -> Result<()> {
        if self.seen.has(&record.dedup_key) {
            return Ok(());
        }
        self.inner.append(record)?;
        self.seen.accept(record.dedup_key.clone());
        Ok(())
    }
    fn flush(&mut self, up_to: u64) -> Result<()> {
        self.inner.flush(up_to)
    }
    fn is_terminal_flush_error(&self, error: &EbaError) -> bool {
        self.inner.is_terminal_flush_error(error)
    }
    fn durable(&self) -> u64 {
        self.inner.durable()
    }
    fn checkpoint(&mut self, seq: u64) -> Result<u64> {
        self.inner.checkpoint(seq)
    }
}
