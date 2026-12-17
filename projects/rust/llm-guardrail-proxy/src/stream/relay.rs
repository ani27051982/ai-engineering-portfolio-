// Author: Animesh Kumar Dubey

//! Rewrites a provider's event stream for the caller: every text delta goes through a
//! [`StreamScanner`] (one per choice or content block), events are re-encoded with the
//! released text, held-back text is flushed before the event that ends its text, and a
//! block ends the stream with the protocol's own "filtered" ending. Usage reported in
//! the stream is collected for the budget. The relay is synchronous and has no I/O, so
//! the tests drive it with hand-written event sequences.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::scanner::{Blocked, RELEASE_STEP, StreamScanner};
use super::sse::{SseEvent, encode};
use crate::guard::FindingRecord;
use crate::policy::CompiledPolicy;
use crate::protocol::Protocol;
use crate::redact::Vault;

/// State of one streamed reply.
#[derive(Debug)]
pub struct StreamRelay {
    protocol: Protocol,
    policy: Arc<CompiledPolicy>,
    vault: Arc<Vault>,
    holdback: usize,
    scanners: BTreeMap<u64, StreamScanner>,
    pass_usage: bool,
    /// Input and output tokens reported by the provider.
    pub usage: (Option<u64>, Option<u64>),
    /// The model the provider reported.
    pub model: Option<String>,
    /// Set once the stream was stopped by a finding.
    pub blocked: Option<FindingRecord>,
    /// Set once the end of the stream was relayed.
    pub done: bool,
    /// Characters of text released to the caller.
    pub released_chars: usize,
    /// Events the provider sent that could not be read (dropped).
    pub dropped_events: u64,
    last_chunk: Option<Value>,
}

impl StreamRelay {
    /// A relay for one reply. `pass_usage` keeps OpenAI's usage chunk, which the proxy
    /// asks for even when the caller did not.
    pub fn new(
        protocol: Protocol,
        policy: Arc<CompiledPolicy>,
        vault: Arc<Vault>,
        holdback: usize,
        pass_usage: bool,
    ) -> Self {
        Self {
            protocol,
            policy,
            vault,
            holdback,
            scanners: BTreeMap::new(),
            pass_usage,
            usage: (None, None),
            model: None,
            blocked: None,
            done: false,
            released_chars: 0,
            dropped_events: 0,
            last_chunk: None,
        }
    }

    /// Every finding of every text, in order.
    pub fn findings(&self) -> Vec<FindingRecord> {
        self.scanners.values().flat_map(|s| s.findings().iter().cloned()).collect()
    }

    fn scanner(&mut self, index: u64) -> &mut StreamScanner {
        let (policy, vault, holdback) = (self.policy.clone(), self.vault.clone(), self.holdback);
        self.scanners
            .entry(index)
            .or_insert_with(|| StreamScanner::new(policy, vault, holdback).with_release_step(RELEASE_STEP))
    }

    /// Handles one provider event; returns the frames to send.
    pub fn on_event(&mut self, ev: &SseEvent) -> Vec<String> {
        if self.done || self.blocked.is_some() {
            return Vec::new();
        }
        match self.protocol {
            Protocol::ChatCompletions => self.openai(ev),
            Protocol::Messages => self.anthropic(ev),
        }
    }

    /// The provider's stream ended (with or without its terminator): flush what is held
    /// back and close the stream properly.
    pub fn on_end(&mut self) -> Vec<String> {
        if self.done || self.blocked.is_some() {
            return Vec::new();
        }
        let mut frames = Vec::new();
        match self.protocol {
            Protocol::ChatCompletions => {
                let indexes: Vec<u64> = self.scanners.keys().copied().collect();
                for i in indexes {
                    match self.scanner(i).finish() {
                        Ok(t) if !t.is_empty() => frames.push(self.openai_text_chunk(i, &t, None)),
                        Ok(_) => {}
                        Err(b) => return self.openai_block(i, b),
                    }
                }
                frames.push(encode(None, "[DONE]"));
            }
            Protocol::Messages => {
                let indexes: Vec<u64> = self.scanners.keys().copied().collect();
                for i in indexes {
                    match self.scanner(i).finish() {
                        Ok(t) if !t.is_empty() => frames.push(anthropic_delta(i, &t)),
                        Ok(_) => {}
                        Err(b) => return self.anthropic_block(i, b),
                    }
                }
            }
        }
        self.done = true;
        frames
    }

    fn count(&mut self, text: &str) {
        self.released_chars += text.chars().count();
    }

    fn openai_text_chunk(&mut self, index: u64, text: &str, finish: Option<&str>) -> String {
        self.count(text);
        let mut chunk = self.last_chunk.clone().unwrap_or_else(|| json!({"object": "chat.completion.chunk"}));
        chunk["choices"] = json!([{"index": index, "delta": {"content": text}, "finish_reason": finish}]);
        if let Some(o) = chunk.as_object_mut() {
            o.remove("usage");
        }
        encode(None, &chunk.to_string())
    }

    fn openai_block(&mut self, index: u64, b: Blocked) -> Vec<String> {
        self.blocked = Some(b.finding);
        self.done = true;
        let msg = self.policy.spec.output.block_message.clone();
        vec![self.openai_text_chunk(index, &format!(" {msg}"), Some("content_filter")), encode(None, "[DONE]")]
    }

    fn openai(&mut self, ev: &SseEvent) -> Vec<String> {
        let data = ev.data.trim();
        if data == "[DONE]" {
            return self.on_end();
        }
        let Ok(mut chunk) = serde_json::from_str::<Value>(data) else {
            self.dropped_events += 1;
            return Vec::new();
        };
        if let Some(m) = chunk.get("model").and_then(Value::as_str) {
            self.model = Some(m.to_string());
        }
        if let Some(u) = chunk.get("usage").filter(|u| u.is_object()) {
            self.usage = (u["prompt_tokens"].as_u64(), u["completion_tokens"].as_u64());
        }
        let mut template = chunk.clone();
        if let Some(o) = template.as_object_mut() {
            o.remove("usage");
        }
        self.last_chunk = Some(template);
        let Some(choices) = chunk.get_mut("choices").and_then(Value::as_array_mut) else {
            self.dropped_events += 1;
            return Vec::new();
        };
        if choices.is_empty() {
            // The usage chunk (stream_options.include_usage).
            return if self.pass_usage { vec![encode(None, &chunk.to_string())] } else { Vec::new() };
        }
        let mut frames = Vec::new();
        let mut kept = Vec::new();
        let taken = std::mem::take(choices);
        for mut choice in taken {
            let index = choice.get("index").and_then(Value::as_u64).unwrap_or(0);
            let finish = choice.get("finish_reason").and_then(Value::as_str).map(str::to_string);
            let content = choice.pointer("/delta/content").and_then(Value::as_str).map(str::to_string);
            let mut text = String::new();
            if let Some(c) = content {
                match self.scanner(index).push(&c) {
                    Ok(t) => text.push_str(&t),
                    Err(b) => return self.openai_block(index, b),
                }
            }
            if finish.is_some() {
                match self.scanner(index).finish() {
                    Ok(t) => text.push_str(&t),
                    Err(b) => return self.openai_block(index, b),
                }
            }
            let delta = choice.get_mut("delta").and_then(Value::as_object_mut);
            let other_delta_fields = delta.as_ref().is_some_and(|d| d.keys().any(|k| k != "content"));
            if let Some(d) = delta {
                if text.is_empty() {
                    d.remove("content");
                } else {
                    d.insert("content".into(), Value::String(text.clone()));
                }
            }
            if !text.is_empty() || finish.is_some() || other_delta_fields {
                self.count(&text);
                kept.push(choice);
            }
        }
        if !kept.is_empty() {
            if let Some(o) = chunk.as_object_mut() {
                o.insert("choices".into(), Value::Array(kept));
                if !self.pass_usage {
                    o.remove("usage");
                }
            }
            frames.push(encode(None, &chunk.to_string()));
        }
        frames
    }

    fn anthropic_block(&mut self, index: u64, b: Blocked) -> Vec<String> {
        self.blocked = Some(b.finding);
        self.done = true;
        let msg = self.policy.spec.output.block_message.clone();
        let text = format!(" {msg}");
        self.count(&text);
        vec![
            anthropic_delta(index, &text),
            encode(Some("content_block_stop"), &json!({"type": "content_block_stop", "index": index}).to_string()),
            encode(
                Some("message_delta"),
                &json!({"type": "message_delta", "delta": {"stop_reason": "refusal", "stop_sequence": null},
                        "usage": {"output_tokens": self.usage.1.unwrap_or(0)}})
                .to_string(),
            ),
            encode(Some("message_stop"), &json!({"type": "message_stop"}).to_string()),
        ]
    }

    fn anthropic(&mut self, ev: &SseEvent) -> Vec<String> {
        let Ok(v) = serde_json::from_str::<Value>(&ev.data) else {
            self.dropped_events += 1;
            return Vec::new();
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or_default().to_string();
        let name = ev.event.clone().unwrap_or_else(|| kind.clone());
        let pass = |v: &Value| vec![encode(Some(&name), &v.to_string())];
        match kind.as_str() {
            "message_start" => {
                if let Some(m) = v.pointer("/message/model").and_then(Value::as_str) {
                    self.model = Some(m.to_string());
                }
                self.usage.0 = v.pointer("/message/usage/input_tokens").and_then(Value::as_u64);
                pass(&v)
            }
            "content_block_delta" => {
                let index = v.get("index").and_then(Value::as_u64).unwrap_or(0);
                if v.pointer("/delta/type").and_then(Value::as_str) != Some("text_delta") {
                    return pass(&v); // tool input JSON and the like pass unchanged
                }
                let text = v.pointer("/delta/text").and_then(Value::as_str).unwrap_or_default().to_string();
                match self.scanner(index).push(&text) {
                    Ok(t) if t.is_empty() => Vec::new(),
                    Ok(t) => {
                        self.count(&t);
                        vec![anthropic_delta(index, &t)]
                    }
                    Err(b) => self.anthropic_block(index, b),
                }
            }
            "content_block_stop" => {
                let index = v.get("index").and_then(Value::as_u64).unwrap_or(0);
                let mut frames = Vec::new();
                if self.scanners.contains_key(&index) {
                    match self.scanner(index).finish() {
                        Ok(t) if !t.is_empty() => {
                            self.count(&t);
                            frames.push(anthropic_delta(index, &t));
                        }
                        Ok(_) => {}
                        Err(b) => return self.anthropic_block(index, b),
                    }
                }
                frames.extend(pass(&v));
                frames
            }
            "message_delta" => {
                if let Some(o) = v.pointer("/usage/output_tokens").and_then(Value::as_u64) {
                    self.usage.1 = Some(o);
                }
                pass(&v)
            }
            "message_stop" => {
                let mut frames = self.on_end();
                frames.extend(pass(&v));
                frames
            }
            _ => pass(&v), // content_block_start, ping, error
        }
    }
}

fn anthropic_delta(index: u64, text: &str) -> String {
    encode(
        Some("content_block_delta"),
        &json!({"type": "content_block_delta", "index": index, "delta": {"type": "text_delta", "text": text}})
            .to_string(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::detect::EntityKind;
    use crate::policy::PolicySet;
    use crate::stream::sse::SseParser;

    fn relay(protocol: Protocol, policy: &str, vault: Vault) -> StreamRelay {
        StreamRelay::new(protocol, PolicySet::example().policy(policy).unwrap(), Arc::new(vault), 32, false)
    }

    fn openai_chunk(content: Option<&str>, finish: Option<&str>) -> SseEvent {
        let mut delta = json!({});
        if let Some(c) = content {
            delta["content"] = json!(c);
        }
        SseEvent {
            data: json!({"id": "c1", "object": "chat.completion.chunk", "model": "gpt-4o-mini",
                         "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
            .to_string(),
            ..Default::default()
        }
    }

    fn texts(frames: &[String]) -> (String, Vec<Value>) {
        let mut p = SseParser::default();
        let mut text = String::new();
        let mut events = Vec::new();
        for f in frames {
            for ev in p.push(f.as_bytes()).unwrap() {
                if ev.data == "[DONE]" {
                    events.push(json!("[DONE]"));
                    continue;
                }
                let v: Value = serde_json::from_str(&ev.data).unwrap();
                if let Some(t) = v.pointer("/choices/0/delta/content").and_then(Value::as_str) {
                    text.push_str(t);
                }
                if let Some(t) = v.pointer("/delta/text").and_then(Value::as_str) {
                    text.push_str(t);
                }
                events.push(v);
            }
        }
        (text, events)
    }

    #[test]
    fn openai_stream_is_masked_restored_and_terminated() {
        let mut v = Vault::new();
        v.placeholder(EntityKind::Email, "ana@example.org");
        let mut r = relay(Protocol::ChatCompletions, "standard", v);
        let mut frames = Vec::new();
        for ev in [
            openai_chunk(Some(""), None),
            openai_chunk(Some("Sent to [EMA"), None),
            openai_chunk(Some("IL_1]; my own is bo@exam"), None),
            openai_chunk(Some("ple.net."), None),
            openai_chunk(None, Some("stop")),
            SseEvent {
                data: json!({"choices": [], "usage": {"prompt_tokens": 9, "completion_tokens": 7}}).to_string(),
                ..Default::default()
            },
            SseEvent { data: "[DONE]".into(), ..Default::default() },
        ] {
            frames.extend(r.on_event(&ev));
        }
        let (text, events) = texts(&frames);
        assert_eq!(text, "Sent to ana@example.org; my own is [REDACTED:EMAIL].");
        assert_eq!(events.last().unwrap(), &json!("[DONE]"));
        assert!(events.iter().any(|e| e.pointer("/choices/0/finish_reason") == Some(&json!("stop"))));
        assert!(!frames.iter().any(|f| f.contains("usage")), "usage chunk is dropped unless asked for");
        assert_eq!(r.usage, (Some(9), Some(7)));
        assert_eq!(r.model.as_deref(), Some("gpt-4o-mini"));
        assert!(r.done && r.blocked.is_none());
        assert_eq!(r.findings().len(), 1);
    }

    #[test]
    fn openai_stream_blocks_on_a_secret_split_over_chunks() {
        let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
        let key = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        let mut frames = Vec::new();
        for piece in ["The deploy key is ", &key[..6], &key[6..13], &key[13..], " and more text after it."] {
            frames.extend(r.on_event(&openai_chunk(Some(piece), None)));
        }
        frames.extend(r.on_event(&openai_chunk(None, Some("stop"))));
        let (text, events) = texts(&frames);
        assert!(!text.contains("AKIA"), "{text}");
        assert!(text.contains("withheld"));
        assert!(events.iter().any(|e| e.pointer("/choices/0/finish_reason") == Some(&json!("content_filter"))));
        assert_eq!(events.last().unwrap(), &json!("[DONE]"));
        assert!(r.blocked.is_some());
        assert!(r.on_event(&openai_chunk(Some("late"), None)).is_empty());
    }

    #[test]
    fn missing_done_still_flushes_and_terminates() {
        let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
        let mut frames = r.on_event(&openai_chunk(Some("short answer"), None));
        assert!(frames.is_empty(), "held back");
        frames.extend(r.on_end());
        let (text, events) = texts(&frames);
        assert_eq!(text, "short answer");
        assert_eq!(events.last().unwrap(), &json!("[DONE]"));
        assert!(r.on_end().is_empty());
        let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
        assert!(r.on_event(&SseEvent { data: "not json".into(), ..Default::default() }).is_empty());
        assert_eq!(r.dropped_events, 1);
    }

    fn an(event: &str, v: Value) -> SseEvent {
        SseEvent { event: Some(event.into()), data: v.to_string(), id: None }
    }

    #[test]
    fn anthropic_stream_flushes_before_block_stop_and_reads_usage() {
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        let mut frames = Vec::new();
        for ev in [
            an(
                "message_start",
                json!({"type": "message_start", "message": {"model": "claude-sonnet-5-5", "usage": {"input_tokens": 12}}}),
            ),
            an(
                "content_block_start",
                json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
            ),
            an(
                "content_block_delta",
                json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Your IP is 10.1."}}),
            ),
            an(
                "content_block_delta",
                json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "2.3 today"}}),
            ),
            an("content_block_stop", json!({"type": "content_block_stop", "index": 0})),
            an(
                "message_delta",
                json!({"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 6}}),
            ),
            an("message_stop", json!({"type": "message_stop"})),
        ] {
            frames.extend(r.on_event(&ev));
        }
        let (text, events) = texts(&frames);
        assert_eq!(text, "Your IP is [REDACTED:IP] today");
        let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
        assert_eq!(kinds.first(), Some(&"message_start"));
        let stop = kinds.iter().position(|k| *k == "content_block_stop").unwrap();
        assert!(kinds[..stop].contains(&"content_block_delta"));
        assert_eq!(kinds.last(), Some(&"message_stop"));
        assert_eq!(r.usage, (Some(12), Some(6)));
        assert_eq!(r.model.as_deref(), Some("claude-sonnet-5-5"));
    }

    #[test]
    fn anthropic_block_ends_with_refusal() {
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        let key = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        let mut frames = r.on_event(&an(
            "content_block_delta",
            json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": format!("key {key}")}}),
        ));
        // Short text waits in the window; the block happens when the block ends.
        frames.extend(r.on_event(&an("content_block_stop", json!({"type": "content_block_stop", "index": 0}))));
        let (text, events) = texts(&frames);
        assert!(!text.contains("AKIA"));
        assert!(events.iter().any(|e| e.pointer("/delta/stop_reason") == Some(&json!("refusal"))));
        assert_eq!(events.last().unwrap()["type"], "message_stop");
    }
}
