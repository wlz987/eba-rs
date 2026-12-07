use crate::errors::{EbaError, Result};
use crate::prelude::*;
pub fn validate_topic(topic: &str) -> Result<()> {
    if topic.is_empty() {
        return Err(EbaError::InvalidTopic("empty topic".into()));
    }
    for seg in topic.split('.') {
        let bytes = seg.as_bytes();
        let Some(first) = bytes.first() else {
            return Err(EbaError::InvalidTopic(format!(
                "empty segment in {}",
                topic
            )));
        };
        if !first.is_ascii_lowercase() {
            return Err(EbaError::InvalidTopic(format!("bad segment {}", seg)));
        }
        for &b in &bytes[1..] {
            if b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' {
                continue;
            }
            return Err(EbaError::InvalidTopic(format!("bad segment {}", seg)));
        }
    }
    Ok(())
}
pub fn split_topic(topic: &str) -> Result<Vec<String>> {
    validate_topic(topic)?;
    Ok(topic.split('.').map(str::to_string).collect())
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Wildcard {
    None,
    Star,
    Globstar,
}
#[derive(Clone, Debug)]
pub struct Pattern {
    pub literal: Vec<String>,
    pub wildcard: Wildcard,
}
pub fn parse_pattern(pattern: &str) -> Result<Pattern> {
    let segs: Vec<&str> = pattern.split('.').collect();
    let last = segs.last().copied().unwrap_or("");
    let wildcard = if last == "*" {
        Wildcard::Star
    } else if last == "**" {
        Wildcard::Globstar
    } else {
        Wildcard::None
    };
    let literal_segs: &[&str] = if wildcard == Wildcard::None {
        &segs[..]
    } else {
        &segs[..segs.len() - 1]
    };
    let literal = literal_segs.iter().map(|s| (*s).to_string()).collect();
    Ok(Pattern { literal, wildcard })
}
impl Pattern {
    pub fn matches(&self, topic: &str) -> bool {
        let mut segs = topic.split('.');
        for literal in &self.literal {
            match segs.next() {
                Some(seg) if seg == literal => {}
                _ => return false,
            }
        }
        let rest = segs.count();
        match self.wildcard {
            Wildcard::None => rest == 0,
            Wildcard::Star => rest == 1,
            Wildcard::Globstar => true,
        }
    }
}
