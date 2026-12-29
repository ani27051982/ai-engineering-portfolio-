// Author: Animesh Kumar Dubey

//! Rewrites a provider's event stream for the caller: every text delta goes through a
//! [`StreamScanner`] (one per choice or content block), events are re-encoded with the
//! released text, held-back text is flushed before the event that ends its text, and a
//! block ends the stream with the protocol's own "filtered" ending. An error the provider
//! reports inside the stream, or a stream that stops before its end, is passed on as an
//! error, never as a finished reply. Usage reported in
//! the stream is collected for the budget. The relay is synchronous and has no I/O, so
//! the tests drive it with hand-written event sequences.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::{Value, json};

use super::scanner::{Blocked, RELEASE_STEP, StreamScanner};
use super::sse::{SseEvent, encode};
use crate::guard::{self, FindingRecord};
use crate::policy::CompiledPolicy;
use crate::protocol::{self, OPENAI_FIELDS, Protocol, ReplyField, Usage};
use crate::redact::{Action, Vault};

/// State of one streamed reply.
#[derive(Debug)]
pub struct StreamRelay {
    protocol: Protocol,
    policy: Arc<CompiledPolicy>,
    vault: Arc<Vault>,
    holdback: usize,
    scanners: BTreeMap<(u64, ReplyField), StreamScanner>,
    pass_usage: bool,
    /// Prompt side of the usage reported by the provider.
    pub input_usage: Option<Usage>,
    /// Reply tokens reported by the provider.
    pub output_tokens: Option<u64>,
    /// The model the provider reported.
    pub model: Option<String>,
    /// Set once the stream was stopped by a finding.
    pub blocked: Option<FindingRecord>,
    /// Set when the provider reported an error or stopped before the end of the reply.
    pub error: Option<String>,
    /// Whether that error is a failure of the provider itself, not of this one request.
    pub provider_failed: bool,
    /// Set when the reply was given up because of a fault in this service.
    pub crashed: bool,
    /// Set once the end of the stream was relayed.
    pub done: bool,
    /// Characters of text released to the caller.
    pub released_chars: usize,
    /// Events the provider sent that could not be read (dropped).
    pub dropped_events: u64,
    last_chunk: Option<Value>,
    /// Choices that have started and not finished (OpenAI).
    unfinished: BTreeSet<u64>,
    /// Whether a finish or stop reason was seen.
    finished: bool,
    /// Findings in tool results and cited passages, which come in one piece.
    quoted: Vec<FindingRecord>,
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
            input_usage: None,
            output_tokens: None,
            model: None,
            blocked: None,
            error: None,
            provider_failed: false,
            crashed: false,
            done: false,
            released_chars: 0,
            dropped_events: 0,
            last_chunk: None,
            unfinished: BTreeSet::new(),
            finished: false,
            quoted: Vec::new(),
        }
    }

    /// Every finding of every text, in order.
    pub fn findings(&self) -> Vec<FindingRecord> {
        self.scanners.values().flat_map(StreamScanner::findings).chain(&self.quoted).cloned().collect()
    }

    fn scanner(&mut self, index: u64, field: ReplyField) -> &mut StreamScanner {
        let (policy, vault, holdback) = (self.policy.clone(), self.vault.clone(), self.holdback);
        self.scanners.entry((index, field)).or_insert_with(|| {
            let s = StreamScanner::new(policy, vault, holdback).with_release_step(RELEASE_STEP);
            if field == ReplyField::Thinking { s.for_signed_text() } else { s }
        })
    }

    /// The fields of a choice or block that have text.
    fn fields_of(&self, index: u64) -> Vec<ReplyField> {
        self.scanners.keys().filter(|(i, _)| *i == index).map(|(_, f)| *f).collect()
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

    /// The provider's bytes ended. A reply that was finished is flushed and closed properly,
    /// even without its terminator; anything else broke off and ends with an error.
    pub fn on_end(&mut self) -> Vec<String> {
        if self.done || self.blocked.is_some() {
            return Vec::new();
        }
        if !self.finished || !self.unfinished.is_empty() {
            return self.fail("the stream ended before the reply was complete", None);
        }
        let mut frames = self.close();
        if self.protocol == Protocol::Messages && self.blocked.is_none() {
            frames.push(encode(Some("message_stop"), &json!({"type": "message_stop"}).to_string()));
        }
        frames
    }

    /// Ends the reply with an error event in the protocol's format. Text that is still held
    /// back is not sent.
    pub fn fail(&mut self, reason: &str, kind: Option<&str>) -> Vec<String> {
        self.provider_failed = !kind.is_some_and(is_request_error);
        self.end_with_error(502, "upstream_stream_error", "the upstream stream broke off", reason, kind)
    }

    /// Ends the reply with an error event after a panic in this service.
    pub fn crash(&mut self) -> Vec<String> {
        self.crashed = true;
        self.end_with_error(500, "internal_error", "internal error", "the check of the stream failed", None)
    }

    fn end_with_error(
        &mut self,
        status: u16,
        code: &str,
        message: &str,
        reason: &str,
        kind: Option<&str>,
    ) -> Vec<String> {
        self.done = true;
        self.error = Some(reason.to_string());
        let mut err = protocol::error_body(self.protocol, status, code, message);
        // The provider's own error type (`overloaded_error`) tells the client whether to retry.
        if let Some(kind) = kind.filter(|k| k.len() <= 64 && k.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')) {
            err["error"]["type"] = json!(kind);
        }
        match self.protocol {
            Protocol::ChatCompletions => vec![encode(None, &err.to_string())],
            Protocol::Messages => vec![encode(Some("error"), &err.to_string())],
        }
    }

    /// The error object of a provider event, if it is one.
    fn provider_error(&mut self, v: &Value) -> Option<Vec<String>> {
        let e = v.get("error").filter(|e| !e.is_null())?;
        let kind = e.get("type").and_then(Value::as_str).unwrap_or("unknown").to_string();
        Some(self.fail(&format!("the provider reported {kind} in the stream"), Some(&kind)))
    }

    /// Flushes everything held back and ends the stream.
    fn close(&mut self) -> Vec<String> {
        let mut frames = Vec::new();
        let keys: Vec<(u64, ReplyField)> = self.scanners.keys().copied().collect();
        for (i, field) in keys {
            match (self.scanner(i, field).finish(), self.protocol) {
                (Ok(t), _) if t.is_empty() => {}
                (Ok(t), Protocol::ChatCompletions) => frames.push(self.openai_text_chunk(i, field, &t, None)),
                (Ok(t), Protocol::Messages) => {
                    self.count(&t);
                    frames.push(anthropic_delta(i, field, &t));
                }
                (Err(b), Protocol::ChatCompletions) => return self.openai_block(i, b),
                (Err(b), Protocol::Messages) => return self.anthropic_block(i, field, b),
            }
        }
        if self.protocol == Protocol::ChatCompletions {
            frames.push(encode(None, "[DONE]"));
        }
        self.done = true;
        frames
    }

    fn count(&mut self, text: &str) {
        self.released_chars += text.chars().count();
    }

    fn openai_text_chunk(&mut self, index: u64, field: ReplyField, text: &str, finish: Option<&str>) -> String {
        self.count(text);
        let mut chunk = self.last_chunk.clone().unwrap_or_else(|| json!({"object": "chat.completion.chunk"}));
        let name = OPENAI_FIELDS.iter().find(|(f, _)| *f == field).map_or("content", |(_, name)| name);
        chunk["choices"] = json!([{"index": index, "delta": {name: text}, "finish_reason": finish}]);
        if let Some(o) = chunk.as_object_mut() {
            o.remove("usage");
        }
        encode(None, &chunk.to_string())
    }

    fn openai_block(&mut self, index: u64, b: Blocked) -> Vec<String> {
        self.blocked = Some(b.finding);
        self.done = true;
        let msg = self.policy.spec.output.block_message.clone();
        let text = format!(" {msg}");
        vec![self.openai_text_chunk(index, ReplyField::Answer, &text, Some("content_filter")), encode(None, "[DONE]")]
    }

    fn openai(&mut self, ev: &SseEvent) -> Vec<String> {
        let data = ev.data.trim();
        if data == "[DONE]" {
            return self.close();
        }
        let Ok(mut chunk) = serde_json::from_str::<Value>(data) else {
            self.dropped_events += 1;
            return Vec::new();
        };
        if let Some(frames) = self.provider_error(&chunk) {
            return frames;
        }
        if let Some(m) = chunk.get("model").and_then(Value::as_str) {
            self.model = Some(m.to_string());
        }
        if let Some(u) = chunk.get("usage").filter(|u| u.is_object()) {
            self.input_usage = protocol::input_usage(self.protocol, u);
            self.output_tokens = protocol::output_usage(self.protocol, u);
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
            if finish.is_some() {
                self.finished = true;
                self.unfinished.remove(&index);
            } else {
                self.unfinished.insert(index);
            }
            let mut released = Vec::new();
            // The reasoning is over when the answer starts.
            let answering = choice.pointer("/delta/content").and_then(Value::as_str).is_some_and(|t| !t.is_empty());
            for (field, name) in OPENAI_FIELDS {
                let text = choice.get("delta").and_then(|d| d.get(name)).and_then(Value::as_str).map(str::to_string);
                let mut out = match text {
                    Some(t) => match self.scanner(index, field).push(&t) {
                        Ok(t) => t,
                        Err(b) => return self.openai_block(index, b),
                    },
                    None => String::new(),
                };
                let over = answering && matches!(field, ReplyField::ReasoningContent | ReplyField::Reasoning);
                if (finish.is_some() || over) && self.scanners.contains_key(&(index, field)) {
                    match self.scanner(index, field).finish() {
                        Ok(t) => out.push_str(&t),
                        Err(b) => return self.openai_block(index, b),
                    }
                }
                self.count(&out);
                released.push((name, out));
            }
            if finish.is_some() && !choice.get("delta").is_some_and(Value::is_object) {
                choice["delta"] = json!({});
            }
            let mut empty = true;
            if let Some(d) = choice.get_mut("delta").and_then(Value::as_object_mut) {
                for (name, out) in released {
                    if !out.is_empty() {
                        d.insert(name.into(), Value::String(out));
                    } else if name == "content" || d.get(name).is_some_and(Value::is_string) {
                        d.remove(name);
                    }
                }
                empty = d.is_empty();
            }
            if !empty || finish.is_some() {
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

    fn anthropic_block(&mut self, index: u64, field: ReplyField, b: Blocked) -> Vec<String> {
        self.blocked = Some(b.finding);
        self.done = true;
        let msg = self.policy.spec.output.block_message.clone();
        let text = format!(" {msg}");
        self.count(&text);
        let stop =
            |i: u64| encode(Some("content_block_stop"), &json!({"type": "content_block_stop", "index": i}).to_string());
        let mut frames = Vec::new();
        let mut index = index;
        if field == ReplyField::Thinking {
            // The message is text, which a thinking block cannot hold: open a block for it.
            frames.push(stop(index));
            index += 1;
        }
        // A quoted text comes with the start of its block, which was not sent.
        if matches!(field, ReplyField::Thinking | ReplyField::Quoted) {
            let start = json!({"type": "content_block_start", "index": index,
                               "content_block": {"type": "text", "text": ""}});
            frames.push(encode(Some("content_block_start"), &start.to_string()));
        }
        frames.extend([
            anthropic_delta(index, ReplyField::Answer, &text),
            stop(index),
            encode(
                Some("message_delta"),
                &json!({"type": "message_delta", "delta": {"stop_reason": "refusal", "stop_sequence": null},
                        "usage": {"output_tokens": self.output_tokens.unwrap_or(0)}})
                .to_string(),
            ),
            encode(Some("message_stop"), &json!({"type": "message_stop"}).to_string()),
        ]);
        frames
    }

    /// Checks texts that come in one piece: the result of a tool or a cited passage.
    fn check_quoted(&mut self, texts: Vec<&mut String>) -> Result<(), Blocked> {
        for text in texts {
            let r = guard::check_output(&self.policy, text, &self.vault);
            let blocking = r.findings.iter().find(|f| f.action == Action::Block).cloned();
            self.quoted.extend(r.findings);
            if let Some(finding) = blocking {
                return Err(Blocked { finding });
            }
            *text = r.text;
        }
        Ok(())
    }

    /// Sends the text of a block through its scanner.
    fn anthropic_text(&mut self, index: u64, field: ReplyField, text: &str) -> Vec<String> {
        match self.scanner(index, field).push(text) {
            Ok(t) if t.is_empty() => Vec::new(),
            Ok(t) => {
                self.count(&t);
                vec![anthropic_delta(index, field, &t)]
            }
            Err(b) => self.anthropic_block(index, field, b),
        }
    }

    /// Sends what is held back of a block.
    fn anthropic_flush(&mut self, index: u64) -> Vec<String> {
        let mut frames = Vec::new();
        for field in self.fields_of(index) {
            match self.scanner(index, field).finish() {
                Ok(t) if t.is_empty() => {}
                Ok(t) => {
                    self.count(&t);
                    frames.push(anthropic_delta(index, field, &t));
                }
                Err(b) => return self.anthropic_block(index, field, b),
            }
        }
        frames
    }

    fn anthropic(&mut self, ev: &SseEvent) -> Vec<String> {
        let Ok(mut v) = serde_json::from_str::<Value>(&ev.data) else {
            self.dropped_events += 1;
            return Vec::new();
        };
        let kind = v.get("type").and_then(Value::as_str).unwrap_or_default().to_string();
        let name = ev.event.clone().unwrap_or_else(|| kind.clone());
        let pass = |v: &Value| vec![encode(Some(&name), &v.to_string())];
        let index = v.get("index").and_then(Value::as_u64).unwrap_or(0);
        if kind == "error" || v.get("error").is_some_and(Value::is_object) {
            let failed = self.provider_error(&v);
            return failed.unwrap_or_else(|| self.fail("the provider reported an error in the stream", None));
        }
        match kind.as_str() {
            "message_start" => {
                if let Some(m) = v.pointer("/message/model").and_then(Value::as_str) {
                    self.model = Some(m.to_string());
                }
                self.input_usage = v.pointer("/message/usage").and_then(|u| protocol::input_usage(self.protocol, u));
                pass(&v)
            }
            "content_block_start" => {
                // Usually empty; text that is already here is checked like a delta.
                let mut first = Vec::new();
                for (field, name) in [(ReplyField::Answer, "text"), (ReplyField::Thinking, "thinking")] {
                    if let Some(Value::String(s)) = v.get_mut("content_block").and_then(|b| b.get_mut(name)) {
                        first.push((field, std::mem::take(s)));
                    }
                }
                if let Some(block) = v.get_mut("content_block") {
                    if let Err(b) = self.check_quoted(protocol::quoted_texts(block)) {
                        return self.anthropic_block(index, ReplyField::Quoted, b);
                    }
                }
                let mut frames = pass(&v);
                for (field, text) in first.into_iter().filter(|(_, t)| !t.is_empty()) {
                    frames.extend(self.anthropic_text(index, field, &text));
                }
                frames
            }
            "content_block_delta" => {
                let text = |name: &str| {
                    v.get("delta").and_then(|d| d.get(name)).and_then(Value::as_str).unwrap_or_default().to_string()
                };
                match v.pointer("/delta/type").and_then(Value::as_str) {
                    Some("text_delta") => self.anthropic_text(index, ReplyField::Answer, &text("text")),
                    Some("thinking_delta") => self.anthropic_text(index, ReplyField::Thinking, &text("thinking")),
                    Some("signature_delta") => {
                        // The signature comes after the last of the text.
                        let mut frames = self.anthropic_flush(index);
                        if self.blocked.is_none() {
                            frames.extend(pass(&v));
                        }
                        frames
                    }
                    Some("citations_delta") => {
                        if let Some(citation) = v.pointer_mut("/delta/citation") {
                            if let Err(b) = self.check_quoted(protocol::citation_texts(citation)) {
                                return self.anthropic_block(index, ReplyField::Answer, b);
                            }
                        }
                        pass(&v)
                    }
                    _ => pass(&v), // tool input JSON and the like pass unchanged
                }
            }
            "content_block_stop" => {
                let mut frames = self.anthropic_flush(index);
                if self.blocked.is_none() {
                    frames.extend(pass(&v));
                }
                frames
            }
            "message_delta" => {
                if let Some(u) = v.get("usage") {
                    // Cumulative; the prompt side is not always repeated.
                    self.output_tokens = protocol::output_usage(self.protocol, u).or(self.output_tokens);
                    self.input_usage = protocol::input_usage(self.protocol, u).or(self.input_usage);
                }
                self.finished |= v.pointer("/delta/stop_reason").is_some_and(Value::is_string);
                pass(&v)
            }
            "message_stop" => {
                let mut frames = self.close();
                if self.blocked.is_none() {
                    frames.extend(pass(&v));
                }
                frames
            }
            _ => pass(&v), // ping
        }
    }
}

/// Whether an error type of either provider is about the request, the key or its quota.
fn is_request_error(kind: &str) -> bool {
    matches!(
        kind,
        "invalid_request_error"
            | "authentication_error"
            | "billing_error"
            | "permission_error"
            | "not_found_error"
            | "request_too_large"
            | "rate_limit_error"
            | "insufficient_quota"
            | "requests"
            | "tokens"
    )
}

fn anthropic_delta(index: u64, field: ReplyField, text: &str) -> String {
    let delta = match field {
        ReplyField::Thinking => json!({"type": "thinking_delta", "thinking": text}),
        _ => json!({"type": "text_delta", "text": text}),
    };
    encode(
        Some("content_block_delta"),
        &json!({"type": "content_block_delta", "index": index, "delta": delta}).to_string(),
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
        assert_eq!((r.input_usage.map(|u| u.input), r.output_tokens), (Some(9), Some(7)));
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
        r.on_event(&openai_chunk(None, Some("stop")));
        let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
        frames.extend(r.on_event(&openai_chunk(Some("short answer"), Some("stop"))));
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
                json!({"type": "message_start", "message": {"model": "claude-sonnet-5-5", "usage": {"input_tokens": 3, "cache_read_input_tokens": 9}}}),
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
        assert_eq!(r.input_usage, Some(Usage { input: 12, cache_read: 9, ..Usage::default() }));
        assert_eq!(r.output_tokens, Some(6));
        assert_eq!(r.model.as_deref(), Some("claude-sonnet-5-5"));
    }

    #[test]
    fn a_provider_error_or_a_broken_stream_is_not_a_finished_reply() {
        let text = openai_chunk(Some("The refund is"), None);
        let error = |v: Value| SseEvent { data: v.to_string(), ..Default::default() };
        for last in [Some(json!({"error": {"message": "server had an error", "type": "server_error"}})), None] {
            let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
            let mut frames = r.on_event(&text);
            frames.extend(last.iter().flat_map(|v| r.on_event(&error(v.clone()))).collect::<Vec<_>>());
            frames.extend(r.on_end());
            let (_, events) = texts(&frames);
            assert_eq!(events.last().unwrap()["error"]["code"], "upstream_stream_error", "{events:?}");
            assert!(r.error.is_some() && r.done);
        }
        let start = an("message_start", json!({"type": "message_start", "message": {"usage": {"input_tokens": 1}}}));
        let overloaded = json!({"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}});
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        r.on_event(&start);
        let (_, events) = texts(&r.on_event(&an("error", overloaded)));
        assert_eq!((&events[0]["type"], &events[0]["error"]["type"]), (&json!("error"), &json!("overloaded_error")));
        assert!(r.error.is_some() && r.on_end().is_empty());
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        r.on_event(&start);
        assert_eq!(texts(&r.on_end()).1[0]["type"], "error", "no message_stop");
    }

    #[test]
    fn thinking_is_released_unedited_or_withheld() {
        let delta = |index: u64, kind: &str, name: &str, text: &str| {
            an(
                "content_block_delta",
                json!({"type": "content_block_delta", "index": index, "delta": {"type": kind, name: text}}),
            )
        };
        let stop = |index: u64| an("content_block_stop", json!({"type": "content_block_stop", "index": index}));
        let play = |thinking: &str| {
            let mut v = Vault::new();
            v.placeholder(EntityKind::Email, "ana@example.org");
            let mut r = relay(Protocol::Messages, "standard", v);
            let mut frames = Vec::new();
            for ev in [
                delta(0, "thinking_delta", "thinking", thinking),
                delta(0, "signature_delta", "signature", "sig"),
                stop(0),
                delta(1, "text_delta", "text", "Hello [EMAIL_1]"),
                stop(1),
            ] {
                frames.extend(r.on_event(&ev));
            }
            (texts(&frames), r)
        };
        let ((text, events), _) = play("They are [EMAIL_1].");
        assert_eq!(text, "Hello ana@example.org");
        assert_eq!(events[0]["delta"]["thinking"], "They are [EMAIL_1].", "not restored: it is signed");
        assert_eq!(events[1]["delta"]["signature"], "sig");
        let ((text, events), r) = play("They wrote to bo@example.net before.");
        assert_eq!(text, "Hello ana@example.org");
        assert_eq!(events[0]["delta"]["signature"], "sig", "the thinking text is withheld");
        assert_eq!(r.findings().len(), 1);
        let key = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        let ((text, events), r) = play(&key);
        assert!(r.blocked.is_some() && text.contains("withheld") && !format!("{events:?}").contains("AKIA"));
        let kinds: Vec<&str> = events.iter().filter_map(|e| e["type"].as_str()).collect();
        let want = ["content_block_stop", "content_block_start", "content_block_delta", "content_block_stop"];
        assert_eq!(kinds[..4], want, "the message is a text block of its own");
    }

    #[test]
    fn tool_results_and_cited_passages_are_checked() {
        let start = |block: Value| {
            an("content_block_start", json!({"type": "content_block_start", "index": 1, "content_block": block}))
        };
        let result = |text: &str| {
            start(json!({"type": "mcp_tool_result", "tool_use_id": "t", "content": [{"type": "text", "text": text}]}))
        };
        let cited = |text: &str| {
            an(
                "content_block_delta",
                json!({"type": "content_block_delta", "index": 1,
                "delta": {"type": "citations_delta", "citation": {"type": "char_location", "cited_text": text}}}),
            )
        };
        let key = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        for event in [&result as &dyn Fn(&str) -> SseEvent, &cited] {
            let mut r = relay(Protocol::Messages, "standard", Vault::new());
            let out = r.on_event(&event("mail bo@example.net")).concat();
            assert!(out.contains("mail [REDACTED:EMAIL]") && !out.contains("bo@"), "{out}");
            assert_eq!(r.findings().len(), 1);
            let (text, events) = texts(&r.on_event(&event(&key)));
            assert!(r.blocked.is_some() && text.contains("withheld") && !format!("{events:?}").contains("AKIA"));
            assert_eq!(events.last().unwrap()["type"], "message_stop");
        }
        // The block of a withheld result was not sent; the message gets a block of its own.
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        let (_, events) = texts(&r.on_event(&result(&key)));
        assert_eq!(events[0]["content_block"]["type"], "text");
    }

    #[test]
    fn only_errors_of_the_provider_itself_are_failures_of_it() {
        for (kind, failed) in [("overloaded_error", true), ("api_error", true), ("rate_limit_error", false)] {
            let mut r = relay(Protocol::Messages, "standard", Vault::new());
            r.on_event(&an("error", json!({"type": "error", "error": {"type": kind, "message": "m"}})));
            assert_eq!((r.error.is_some(), r.provider_failed), (true, failed), "{kind}");
        }
        let mut r = relay(Protocol::Messages, "standard", Vault::new());
        assert!(r.crash().concat().contains("internal_error"));
        assert!(r.crashed && !r.provider_failed && r.done);
    }

    #[test]
    fn reasoning_and_refusals_are_masked_in_their_own_fields() {
        let mut r = relay(Protocol::ChatCompletions, "standard", Vault::new());
        let chunk = |delta: Value, finish: Option<&str>| SseEvent {
            data: json!({"choices": [{"index": 0, "delta": delta, "finish_reason": finish}]}).to_string(),
            ..Default::default()
        };
        let mut frames = r.on_event(&chunk(json!({"role": "assistant", "content": null, "refusal": null}), None));
        frames.extend(r.on_event(&chunk(json!({"reasoning_content": "bo@example"}), None)));
        frames.extend(r.on_event(&chunk(json!({"reasoning_content": ".net asks."}), None)));
        frames.extend(r.on_event(&chunk(json!({"content": "Hi"}), None)));
        frames.extend(r.on_event(&chunk(json!({"refusal": "Not for bo@example.net"}), Some("stop"))));
        let (text, events) = texts(&frames);
        assert_eq!(text, "Hi");
        assert_eq!(events[0]["choices"][0]["delta"]["role"], "assistant");
        assert_eq!(events[1]["choices"][0]["delta"]["reasoning_content"], "[REDACTED:EMAIL] asks.");
        assert_eq!(events.last().unwrap()["choices"][0]["delta"]["refusal"], "Not for [REDACTED:EMAIL]");
        assert!(!format!("{events:?}").contains("bo@example"));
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
