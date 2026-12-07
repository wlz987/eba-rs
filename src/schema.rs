use crate::envelope::{Envelope, Header};
use crate::errors::{EbaError, Result};
use crate::prelude::*;
use crate::value::Value;
pub type Migrator = fn(Value, u32) -> Result<Value>;
pub type Validator = fn(&Value) -> Result<()>;
pub struct TopicSchema {
    topic: String,
    current: u32,
    migrators: BTreeMap<u32, Migrator>,
    validator: Option<Validator>,
}
fn error_text(error: &EbaError) -> String {
    let text = error.to_string();
    text.split_once(": ")
        .map(|(_, msg)| msg.to_string())
        .unwrap_or(text)
}
impl TopicSchema {
    pub fn new(current: u32) -> Self {
        Self {
            topic: String::new(),
            current,
            migrators: BTreeMap::new(),
            validator: None,
        }
    }
    pub fn with_migrator(mut self, from: u32, m: Migrator) -> Self {
        self.migrators.insert(from, m);
        self
    }
    pub fn with_validator(mut self, v: Validator) -> Self {
        self.validator = Some(v);
        self
    }
    pub fn current(&self) -> u32 {
        self.current
    }
    fn validate_raw(&self, payload: &Value) -> Result<()> {
        match &self.validator {
            Some(v) => v(payload),
            None => Ok(()),
        }
    }
    pub fn check(&self, payload: &Value) -> Result<u32> {
        self.validate_raw(payload).map_err(|e| {
            EbaError::Other(format!(
                "invalid {}@{}: {}",
                self.topic,
                self.current,
                error_text(&e)
            ))
        })?;
        Ok(self.current)
    }
    pub fn migrate(&self, payload: Value, from: u32) -> Result<Value> {
        if from > self.current {
            return Err(EbaError::Other(format!(
                "unsupported future schema version for {}: {}",
                self.topic, from
            )));
        }
        if from == self.current {
            return Ok(payload);
        }
        let m = self.migrators.get(&from).ok_or_else(|| {
            EbaError::Other(format!(
                "no migration for {}@{} -> {}",
                self.topic, from, self.current
            ))
        })?;
        let migrated = m(payload, from).map_err(|e| {
            EbaError::Other(format!(
                "invalid {}@{} after migration: {}",
                self.topic,
                self.current,
                error_text(&e)
            ))
        })?;
        self.validate_raw(&migrated).map_err(|e| {
            EbaError::Other(format!(
                "invalid {}@{} after migration: {}",
                self.topic,
                self.current,
                error_text(&e)
            ))
        })?;
        Ok(migrated)
    }
}
pub struct SchemaRegistry {
    topics: BTreeMap<String, TopicSchema>,
}
impl SchemaRegistry {
    pub fn new() -> Self {
        Self {
            topics: BTreeMap::new(),
        }
    }
    pub fn register(&mut self, topic: impl Into<String>, mut schema: TopicSchema) -> Result<()> {
        let topic = topic.into();
        if let Some(existing) = self.topics.get(&topic) {
            if schema.current <= existing.current() {
                return Err(EbaError::Other(format!(
                    "schema {} is already at version {}",
                    topic,
                    existing.current()
                )));
            }
        }
        schema.topic = topic.clone();
        self.topics.insert(topic, schema);
        Ok(())
    }
    pub fn version(&self, topic: &str) -> u32 {
        self.topics.get(topic).map(|s| s.current()).unwrap_or(1)
    }
    pub fn size(&self) -> usize {
        self.topics.len()
    }
    pub fn check(&self, topic: &str, payload: &Value) -> Result<u32> {
        match self.topics.get(topic) {
            Some(s) => s.check(payload),
            None => Ok(1),
        }
    }
    pub fn migrate(&self, topic: &str, payload: Value, from: u32) -> Result<Value> {
        match self.topics.get(topic) {
            Some(s) => s.migrate(payload, from),
            None => Err(EbaError::Other(format!("no schema for {}", topic))),
        }
    }
    pub fn migrate_envelope(&self, envelope: &Envelope) -> Result<Envelope> {
        let topic = &envelope.header.topic;
        let current = self.version(topic);
        let from = envelope.header.sv;
        if from == current {
            return Ok(envelope.clone());
        }
        let migrated = self.migrate(topic, envelope.payload.clone(), from)?;
        let mut header: Header = envelope.header.clone();
        header.sv = current;
        Ok(Envelope::from_parts(header, migrated, envelope.is_sealed()))
    }
}
impl Default for SchemaRegistry {
    fn default() -> Self {
        Self::new()
    }
}
