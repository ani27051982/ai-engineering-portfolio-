// Author: Animesh Kumar Dubey

//! The deterministic stand-in upstream. It is not a language model and says so in every
//! reply: it echoes the (already redacted) last user message, so a caller can see what
//! the provider would have received, and it answers structured-output requests with an
//! instance built from the JSON Schema. A few markers in the prompt make it misbehave on
//! purpose, for demos and tests:
//!
//! * `[[standin:pii]]`: the reply contains an e-mail address and a phone number.
//! * `[[standin:leak]]`: the reply contains an access-key-shaped secret.
//! * `[[standin:badjson]]`: the first structured reply is malformed (the repair call
//!   then gets a valid one).
//! * `[[standin:fail:503]]`: the call fails with that status.
//! * `[[standin:slow:20]]`: 20 ms between streamed chunks.
//!
//! It speaks both protocols, in process (policy kind `standin`) and over HTTP
//! (`guard standin`), which the latency benchmark uses as a local provider.

use std::time::Duration;

use async_trait::async_trait;
use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value, json};

use super::{ByteStream, Upstream, UpstreamError, UpstreamReply};
use crate::policy::UpstreamSpec;
use crate::protocol::{self, Protocol, Role};
use crate::stream::sse::encode;
use crate::tokens;

/// Model name the stand-in reports.
pub const STANDIN_MODEL: &str = "guard-standin";

/// Text the proxy puts into a repair request; the stand-in looks for it.
pub const REPAIR_MARKER: &str = "did not match the required JSON Schema";

fn last_user_text(protocol: Protocol, body: &Value) -> String {
    let mut copy = body.clone();
    let mut last = String::new();
    protocol::for_each_request_text(protocol, &mut copy, &mut |role, t| {
        if role == Role::User {
            last = t.clone();
        }
    });
    last
}

fn all_text(protocol: Protocol, body: &Value) -> String {
    let mut copy = body.clone();
    let mut s = String::new();
    protocol::for_each_request_text(protocol, &mut copy, &mut |_, t| {
        s.push_str(t);
        s.push('\n');
    });
    s
}

fn marker_number(text: &str, name: &str) -> Option<u64> {
    let tag = format!("[[standin:{name}:");
    let start = text.find(&tag)? + tag.len();
    let end = text[start..].find("]]")? + start;
    text[start..end].parse().ok()
}

/// The JSON Schema a request asks for: OpenAI `response_format.json_schema.schema`, or
/// the `<json-schema>` block the proxy adds to an Anthropic system prompt.
pub fn requested_schema(protocol: Protocol, body: &Value) -> Option<Value> {
    if let Some(s) = body.pointer("/response_format/json_schema/schema") {
        return Some(s.clone());
    }
    let text = all_text(protocol, body);
    let start = text.find("<json-schema>")? + "<json-schema>".len();
    let end = text[start..].find("</json-schema>")? + start;
    serde_json::from_str(&text[start..end]).ok()
}

/// A deterministic instance of `schema`: required properties, the first enum value that
/// occurs in `hint` (else the first), strings from `hint` within their length limits.
pub fn example_instance(schema: &Value, hint: &str) -> Value {
    let lower = hint.to_lowercase();
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        let found = values.iter().find(|v| v.as_str().is_some_and(|s| lower.contains(&s.to_lowercase())));
        return found.or(values.first()).cloned().unwrap_or(Value::Null);
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("object") => {
            let mut obj = serde_json::Map::new();
            let props = schema.get("properties").and_then(Value::as_object);
            let required: Vec<&str> = schema
                .get("required")
                .and_then(Value::as_array)
                .map(|r| r.iter().filter_map(Value::as_str).collect())
                .unwrap_or_default();
            if let Some(props) = props {
                for (name, sub) in props {
                    if required.contains(&name.as_str()) {
                        obj.insert(name.clone(), example_instance(sub, hint));
                    }
                }
            }
            Value::Object(obj)
        }
        Some("array") => {
            let n = schema.get("minItems").and_then(Value::as_u64).unwrap_or(0);
            let item = schema.get("items").cloned().unwrap_or(json!({}));
            Value::Array((0..n).map(|_| example_instance(&item, hint)).collect())
        }
        Some("integer") => json!(schema.get("minimum").and_then(Value::as_i64).unwrap_or(0)),
        Some("number") => json!(schema.get("minimum").and_then(Value::as_f64).unwrap_or(0.0)),
        Some("boolean") => json!(false),
        Some("string") => {
            let max = schema.get("maxLength").and_then(Value::as_u64).unwrap_or(200) as usize;
            let min = schema.get("minLength").and_then(Value::as_u64).unwrap_or(0) as usize;
            let mut s: String =
                hint.split_whitespace().collect::<Vec<_>>().join(" ").chars().take(max.min(120)).collect();
            while s.chars().count() < min {
                s.push('.');
            }
            json!(s)
        }
        _ => Value::Null,
    }
}

/// The reply text for a request, or an HTTP status to fail with.
pub fn reply_text(protocol: Protocol, body: &Value) -> Result<String, u16> {
    let all = all_text(protocol, body);
    if let Some(code) = marker_number(&all, "fail") {
        return Err(u16::try_from(code).unwrap_or(500));
    }
    let last = last_user_text(protocol, body);
    if let Some(schema) = requested_schema(protocol, body) {
        if all.contains("[[standin:badjson]]") && !all.contains(REPAIR_MARKER) {
            return Ok(r#"{"category": "billing", "priority": "#.to_string());
        }
        let hint = last.replace("[[standin:badjson]]", "");
        return Ok(example_instance(&schema, hint.trim()).to_string());
    }
    if all.contains("[[standin:leak]]") {
        // Built at run time so that no key-shaped literal sits in the source.
        let key = format!("{}{}", "AKIA", "STANDINEXAMPLE01");
        return Ok(format!(
            "Stand-in reply (no model was called). The deployment key is {key}. Call +1 (415) 555-0100 if it fails."
        ));
    }
    if all.contains("[[standin:pii]]") {
        return Ok("Stand-in reply (no model was called). I will write to ana.stand-in@example.com and call +44 20 7946 0958 tomorrow.".into());
    }
    let echo: String = last.chars().take(400).collect();
    Ok(format!(
        "Stand-in reply (no model was called). Your last message had {} characters: \"{}\"",
        last.chars().count(),
        echo
    ))
}

/// Splits text into small, uneven chunks (3 to 11 bytes) at character boundaries, so
/// streamed values are split the way real token streams split them.
pub fn chunks(text: &str) -> Vec<String> {
    const SIZES: [usize; 5] = [3, 7, 5, 11, 4];
    let mut out = Vec::new();
    let mut rest = text;
    let mut i = 0;
    while !rest.is_empty() {
        let mut n = SIZES[i % SIZES.len()].min(rest.len());
        while !rest.is_char_boundary(n) {
            n += 1;
        }
        out.push(rest[..n].to_string());
        rest = &rest[n..];
        i += 1;
    }
    out
}

fn usage(protocol: Protocol, body: &Value, text: &str) -> (u64, u64) {
    let input = all_text(protocol, body);
    (tokens::estimate_messages([input.as_str()], protocol::message_count(body)) as u64, tokens::estimate(text) as u64)
}

/// A complete (non-streamed) reply body.
pub fn reply_json(protocol: Protocol, body: &Value, text: &str) -> Value {
    let (i, o) = usage(protocol, body, text);
    match protocol {
        Protocol::ChatCompletions => json!({
            "id": "chatcmpl-standin",
            "object": "chat.completion",
            "created": 0,
            "model": STANDIN_MODEL,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": text}, "finish_reason": "stop"}],
            "usage": {"prompt_tokens": i, "completion_tokens": o, "total_tokens": i + o}
        }),
        Protocol::Messages => json!({
            "id": "msg_standin",
            "type": "message",
            "role": "assistant",
            "model": STANDIN_MODEL,
            "content": [{"type": "text", "text": text}],
            "stop_reason": "end_turn",
            "stop_sequence": null,
            "usage": {"input_tokens": i, "output_tokens": o}
        }),
    }
}

/// The SSE frames of a streamed reply, in the protocol's format.
pub fn reply_frames(protocol: Protocol, body: &Value, text: &str) -> Vec<String> {
    let (i, o) = usage(protocol, body, text);
    let pieces = chunks(text);
    match protocol {
        Protocol::ChatCompletions => {
            let chunk = |delta: Value, finish: Value| {
                encode(
                    None,
                    &json!({"id": "chatcmpl-standin", "object": "chat.completion.chunk", "created": 0, "model": STANDIN_MODEL,
                            "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})
                    .to_string(),
                )
            };
            let mut frames = vec![chunk(json!({"role": "assistant", "content": ""}), Value::Null)];
            frames.extend(pieces.iter().map(|p| chunk(json!({"content": p}), Value::Null)));
            frames.push(chunk(json!({}), json!("stop")));
            if body.pointer("/stream_options/include_usage").and_then(Value::as_bool) == Some(true) {
                frames.push(encode(
                    None,
                    &json!({"id": "chatcmpl-standin", "object": "chat.completion.chunk", "created": 0, "model": STANDIN_MODEL,
                            "choices": [], "usage": {"prompt_tokens": i, "completion_tokens": o, "total_tokens": i + o}})
                    .to_string(),
                ));
            }
            frames.push(encode(None, "[DONE]"));
            frames
        }
        Protocol::Messages => {
            let ev = |name: &str, v: Value| encode(Some(name), &v.to_string());
            let mut frames = vec![
                ev(
                    "message_start",
                    json!({"type": "message_start", "message": {"id": "msg_standin", "type": "message", "role": "assistant",
                    "model": STANDIN_MODEL, "content": [], "stop_reason": null, "usage": {"input_tokens": i, "output_tokens": 0}}}),
                ),
                ev(
                    "content_block_start",
                    json!({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}),
                ),
            ];
            frames.extend(pieces.iter().map(|p| {
                ev(
                    "content_block_delta",
                    json!({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": p}}),
                )
            }));
            frames.push(ev("content_block_stop", json!({"type": "content_block_stop", "index": 0})));
            frames.push(ev(
                "message_delta",
                json!({"type": "message_delta", "delta": {"stop_reason": "end_turn", "stop_sequence": null}, "usage": {"output_tokens": o}}),
            ));
            frames.push(ev("message_stop", json!({"type": "message_stop"})));
            frames
        }
    }
}

fn frame_stream(frames: Vec<String>, delay: Duration) -> ByteStream {
    Box::pin(futures::stream::iter(frames).then(move |f| async move {
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        Ok::<_, UpstreamError>(Bytes::from(f))
    }))
}

fn delay_for(protocol: Protocol, body: &Value, default: Duration) -> Duration {
    marker_number(&all_text(protocol, body), "slow").map_or(default, Duration::from_millis)
}

/// The stand-in as an in-process upstream.
pub struct StandinUpstream {
    spec: UpstreamSpec,
}

impl StandinUpstream {
    /// Creates it.
    pub fn new(spec: UpstreamSpec) -> Self {
        Self { spec }
    }
}

#[async_trait]
impl Upstream for StandinUpstream {
    fn spec(&self) -> &UpstreamSpec {
        &self.spec
    }
    fn available(&self) -> bool {
        true
    }
    fn supports(&self, _: Protocol) -> bool {
        true
    }
    async fn send(&self, protocol: Protocol, body: &Value, stream: bool) -> Result<UpstreamReply, UpstreamError> {
        let text =
            reply_text(protocol, body).map_err(|code| UpstreamError::status(code, "stand-in failure marker", None))?;
        if stream {
            Ok(UpstreamReply::Stream(frame_stream(
                reply_frames(protocol, body, &text),
                delay_for(protocol, body, Duration::ZERO),
            )))
        } else {
            Ok(UpstreamReply::Json { status: 200, body: reply_json(protocol, body, &text) })
        }
    }
}

#[derive(Clone)]
struct ServerState {
    delay: Duration,
}

async fn serve(protocol: Protocol, state: ServerState, body: Value) -> Response {
    let text = match reply_text(protocol, &body) {
        Ok(t) => t,
        Err(code) => {
            let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            return (status, Json(protocol::error_body(protocol, code, "standin_failure", "stand-in failure marker")))
                .into_response();
        }
    };
    if protocol::is_stream(&body) {
        let frames = reply_frames(protocol, &body, &text);
        let stream = frame_stream(frames, delay_for(protocol, &body, state.delay))
            .map(|r| r.map_err(|e| std::io::Error::other(e.to_string())));
        Response::builder()
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header(header::CACHE_CONTROL, "no-cache")
            .body(Body::from_stream(stream))
            .expect("response")
    } else {
        Json(reply_json(protocol, &body, &text)).into_response()
    }
}

/// The stand-in as an HTTP server: `POST /v1/chat/completions` and `POST /v1/messages`.
/// `delay` is the default pause between streamed chunks.
pub fn router(delay: Duration) -> axum::Router {
    axum::Router::new()
        .route(
            "/v1/chat/completions",
            post(|State(s): State<ServerState>, Json(b): Json<Value>| serve(Protocol::ChatCompletions, s, b)),
        )
        .route(
            "/v1/messages",
            post(|State(s): State<ServerState>, Json(b): Json<Value>| serve(Protocol::Messages, s, b)),
        )
        .with_state(ServerState { delay })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream::sse::SseParser;

    fn chat(text: &str) -> Value {
        json!({"model": "gpt-4o-mini", "messages": [{"role": "user", "content": text}]})
    }

    #[test]
    fn echoes_the_redacted_prompt_and_labels_itself() {
        let t = reply_text(Protocol::ChatCompletions, &chat("hello [EMAIL_1]")).unwrap();
        assert!(t.starts_with("Stand-in reply (no model was called)"));
        assert!(t.contains("hello [EMAIL_1]"));
        assert_eq!(reply_text(Protocol::ChatCompletions, &chat("x [[standin:fail:503]]")), Err(503));
    }

    #[test]
    fn schema_requests_get_valid_instances_except_the_first_bad_one() {
        let schema = json!({"type": "object", "required": ["category", "priority", "summary"], "additionalProperties": false,
            "properties": {"category": {"type": "string", "enum": ["billing", "technical"]},
                           "priority": {"type": "string", "enum": ["low", "urgent"]},
                           "summary": {"type": "string", "minLength": 1, "maxLength": 20}}});
        let mut body = chat("Urgent technical problem with login");
        body["response_format"] = json!({"type": "json_schema", "json_schema": {"name": "t", "schema": schema}});
        let v: Value = serde_json::from_str(&reply_text(Protocol::ChatCompletions, &body).unwrap()).unwrap();
        assert_eq!(v["category"], "technical");
        assert_eq!(v["priority"], "urgent");
        assert!(v["summary"].as_str().unwrap().chars().count() <= 20);
        assert!(jsonschema::validator_for(&schema).unwrap().is_valid(&v));

        body["messages"][0]["content"] = json!("[[standin:badjson]] invoice question");
        assert!(serde_json::from_str::<Value>(&reply_text(Protocol::ChatCompletions, &body).unwrap()).is_err());
        body["messages"]
            .as_array_mut()
            .unwrap()
            .push(json!({"role": "user", "content": format!("Your reply {REPAIR_MARKER}.")}));
        let v: Value = serde_json::from_str(&reply_text(Protocol::ChatCompletions, &body).unwrap()).unwrap();
        assert!(jsonschema::validator_for(&schema).unwrap().is_valid(&v));
    }

    #[test]
    fn anthropic_schema_comes_from_the_system_block() {
        let body = json!({"model": "m", "max_tokens": 5, "system": "Reply in JSON. <json-schema>{\"type\":\"object\",\"required\":[\"ok\"],\"properties\":{\"ok\":{\"type\":\"boolean\"}}}</json-schema>",
                          "messages": [{"role": "user", "content": "go"}]});
        assert_eq!(reply_text(Protocol::Messages, &body).unwrap(), r#"{"ok":false}"#);
    }

    #[test]
    fn chunks_cover_the_text_and_respect_char_boundaries() {
        let t = "Grüße aus München, 你好!";
        let c = chunks(t);
        assert_eq!(c.concat(), t);
        assert!(c.len() > 3);
    }

    #[test]
    fn streams_parse_in_both_protocols() {
        for protocol in [Protocol::ChatCompletions, Protocol::Messages] {
            let mut body = chat("hi");
            body["max_tokens"] = json!(10);
            body["stream_options"] = json!({"include_usage": true});
            let frames = reply_frames(protocol, &body, "hello world");
            let mut p = SseParser::default();
            let evs: Vec<_> = frames.iter().flat_map(|f| p.push(f.as_bytes()).unwrap()).collect();
            assert!(evs.len() >= 5);
            let json = reply_json(protocol, &body, "hello world");
            assert_eq!(protocol::response_text(protocol, &json), "hello world");
            assert!(protocol::usage(protocol, &json).is_some());
        }
    }

    #[tokio::test]
    async fn in_process_upstream_answers_both_ways() {
        let spec: UpstreamSpec = serde_yaml::from_str("{id: s, kind: standin}").unwrap();
        let up = StandinUpstream::new(spec);
        assert!(matches!(
            up.send(Protocol::ChatCompletions, &chat("a"), false).await.unwrap(),
            UpstreamReply::Json { status: 200, .. }
        ));
        let UpstreamReply::Stream(s) = up.send(Protocol::ChatCompletions, &chat("a"), true).await.unwrap() else {
            panic!()
        };
        assert!(s.count().await > 3);
        let e = up.send(Protocol::ChatCompletions, &chat("[[standin:fail:502]]"), false).await.unwrap_err();
        assert!(e.retryable);
    }
}
