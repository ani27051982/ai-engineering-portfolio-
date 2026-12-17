// Author: Animesh Kumar Dubey

//! The two wire protocols the proxy speaks: OpenAI chat completions and Anthropic
//! messages. Request and response bodies are kept as JSON values so that fields this
//! proxy does not know about (tools, response formats, metadata) pass through
//! unchanged; only the text parts are read and rewritten.

use serde::Serialize;
use serde_json::{Value, json};

/// Which API a request came in on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Protocol {
    /// `POST /v1/chat/completions`.
    ChatCompletions,
    /// `POST /v1/messages`.
    Messages,
}

impl Protocol {
    /// Route name used in decisions and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::ChatCompletions => "chat_completions",
            Protocol::Messages => "messages",
        }
    }
}

/// Who wrote a piece of text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    /// System or developer instructions (the application's own text).
    System,
    /// The end user.
    User,
    /// Earlier model turns.
    Assistant,
    /// Tool or function results (untrusted, like user text).
    Tool,
}

impl Role {
    fn parse(s: &str) -> Role {
        match s {
            "system" | "developer" => Role::System,
            "assistant" => Role::Assistant,
            "tool" | "function" => Role::Tool,
            _ => Role::User,
        }
    }

    /// Whether text of this role is scored for prompt injection (text the application
    /// did not write itself).
    pub fn untrusted(self) -> bool {
        matches!(self, Role::User | Role::Tool)
    }
}

/// A request rejected before any check ran.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct BadRequest(pub String);

/// Checks the shape the proxy relies on.
pub fn validate_request(protocol: Protocol, body: &Value) -> Result<(), BadRequest> {
    let obj = body.as_object().ok_or_else(|| BadRequest("the body must be a JSON object".into()))?;
    match obj.get("model") {
        Some(Value::String(m)) if !m.is_empty() => {}
        _ => return Err(BadRequest("model is required".into())),
    }
    let messages = obj
        .get("messages")
        .and_then(Value::as_array)
        .filter(|m| !m.is_empty())
        .ok_or_else(|| BadRequest("messages must be a non-empty array".into()))?;
    for (i, m) in messages.iter().enumerate() {
        if m.get("role").and_then(Value::as_str).is_none() {
            return Err(BadRequest(format!("messages[{i}].role is required")));
        }
    }
    if protocol == Protocol::Messages && obj.get("max_tokens").and_then(Value::as_u64).is_none() {
        return Err(BadRequest("max_tokens is required".into()));
    }
    if let Some(s) = obj.get("stream") {
        if !s.is_boolean() {
            return Err(BadRequest("stream must be a boolean".into()));
        }
    }
    Ok(())
}

/// The requested model.
pub fn model(body: &Value) -> &str {
    body.get("model").and_then(Value::as_str).unwrap_or("")
}

/// Whether the caller asked for a streamed reply.
pub fn is_stream(body: &Value) -> bool {
    body.get("stream").and_then(Value::as_bool).unwrap_or(false)
}

/// The output token limit of the request, if it has one.
pub fn max_tokens(body: &Value) -> Option<u64> {
    body.get("max_completion_tokens").or_else(|| body.get("max_tokens")).and_then(Value::as_u64)
}

fn visit_content(content: &mut Value, role: Role, f: &mut dyn FnMut(Role, &mut String)) {
    match content {
        Value::String(s) => f(role, s),
        Value::Array(parts) => {
            for part in parts {
                match part.get("type").and_then(Value::as_str) {
                    Some("text") | Some("input_text") => {
                        if let Some(Value::String(s)) = part.get_mut("text") {
                            f(role, s);
                        }
                    }
                    // Anthropic tool results carry their own content (string or blocks).
                    Some("tool_result") => {
                        if let Some(c) = part.get_mut("content") {
                            visit_content(c, Role::Tool, f);
                        }
                    }
                    _ => {}
                }
            }
        }
        _ => {}
    }
}

/// Calls `f` with every text of a request (system prompt, message contents, text parts
/// and tool results), in order, allowing it to be rewritten.
pub fn for_each_request_text(protocol: Protocol, body: &mut Value, f: &mut dyn FnMut(Role, &mut String)) {
    if protocol == Protocol::Messages {
        if let Some(system) = body.get_mut("system") {
            visit_content(system, Role::System, f);
        }
    }
    if let Some(Value::Array(messages)) = body.get_mut("messages") {
        for m in messages {
            let role = Role::parse(m.get("role").and_then(Value::as_str).unwrap_or("user"));
            if let Some(c) = m.get_mut("content") {
                visit_content(c, role, f);
            }
        }
    }
}

/// Number of messages (for the token estimate's framing overhead).
pub fn message_count(body: &Value) -> usize {
    body.get("messages").and_then(Value::as_array).map_or(0, Vec::len)
}

/// Calls `f` with every text of a non-streamed reply, allowing it to be rewritten.
pub fn for_each_response_text(protocol: Protocol, body: &mut Value, f: &mut dyn FnMut(&mut String)) {
    match protocol {
        Protocol::ChatCompletions => {
            if let Some(Value::Array(choices)) = body.get_mut("choices") {
                for c in choices {
                    if let Some(Value::String(s)) = c.pointer_mut("/message/content") {
                        f(s);
                    }
                }
            }
        }
        Protocol::Messages => {
            if let Some(Value::Array(blocks)) = body.get_mut("content") {
                for b in blocks {
                    if b.get("type").and_then(Value::as_str) == Some("text") {
                        if let Some(Value::String(s)) = b.get_mut("text") {
                            f(s);
                        }
                    }
                }
            }
        }
    }
}

/// The reply's text, concatenated.
pub fn response_text(protocol: Protocol, body: &Value) -> String {
    let mut copy = body.clone();
    let mut out = String::new();
    for_each_response_text(protocol, &mut copy, &mut |s| out.push_str(s));
    out
}

/// Marks a non-streamed reply as withheld: its text becomes `message` and the finish
/// reason says why.
pub fn withhold_response(protocol: Protocol, body: &mut Value, message: &str) {
    match protocol {
        Protocol::ChatCompletions => {
            if let Some(Value::Array(choices)) = body.get_mut("choices") {
                for c in choices {
                    c["message"]["content"] = json!(message);
                    c["finish_reason"] = json!("content_filter");
                }
            }
        }
        Protocol::Messages => {
            body["content"] = json!([{"type": "text", "text": message}]);
            body["stop_reason"] = json!("refusal");
        }
    }
}

/// Input and output token counts reported by the provider.
pub fn usage(protocol: Protocol, body: &Value) -> Option<(u64, u64)> {
    let u = body.get("usage")?;
    let (i, o) = match protocol {
        Protocol::ChatCompletions => ("prompt_tokens", "completion_tokens"),
        Protocol::Messages => ("input_tokens", "output_tokens"),
    };
    Some((u.get(i)?.as_u64()?, u.get(o)?.as_u64()?))
}

/// An error body in the protocol's format.
pub fn error_body(protocol: Protocol, status: u16, code: &str, message: &str) -> Value {
    match protocol {
        Protocol::ChatCompletions => json!({
            "error": {"message": message, "type": error_type(status), "code": code, "param": null}
        }),
        Protocol::Messages => json!({
            "type": "error",
            "error": {"type": anthropic_error_type(status), "message": message, "code": code}
        }),
    }
}

fn error_type(status: u16) -> &'static str {
    match status {
        400 | 413 | 422 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        429 => "rate_limit_error",
        _ => "api_error",
    }
}

fn anthropic_error_type(status: u16) -> &'static str {
    match status {
        400 | 413 | 422 => "invalid_request_error",
        401 => "authentication_error",
        403 => "permission_error",
        429 => "rate_limit_error",
        529 => "overloaded_error",
        _ => "api_error",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn openai_texts_include_parts_and_roles() {
        let mut body = json!({
            "model": "m",
            "messages": [
                {"role": "system", "content": "sys"},
                {"role": "user", "content": [{"type": "text", "text": "hello"}, {"type": "image_url", "image_url": {"url": "x"}}]},
                {"role": "tool", "content": "tool out", "tool_call_id": "1"}
            ]
        });
        let mut seen = vec![];
        for_each_request_text(Protocol::ChatCompletions, &mut body, &mut |r, s| {
            seen.push((r, s.clone()));
            s.make_ascii_uppercase();
        });
        assert_eq!(
            seen,
            vec![(Role::System, "sys".into()), (Role::User, "hello".into()), (Role::Tool, "tool out".into())]
        );
        assert_eq!(body["messages"][1]["content"][0]["text"], "HELLO");
        assert_eq!(body["messages"][1]["content"][1]["image_url"]["url"], "x", "other parts pass through");
        assert_eq!(message_count(&body), 3);
    }

    #[test]
    fn anthropic_texts_include_system_blocks_and_tool_results() {
        let mut body = json!({
            "model": "m", "max_tokens": 10,
            "system": [{"type": "text", "text": "rules"}],
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "q"},
                {"type": "tool_result", "tool_use_id": "t", "content": [{"type": "text", "text": "result"}]}
            ]}]
        });
        let mut seen = vec![];
        for_each_request_text(Protocol::Messages, &mut body, &mut |r, s| seen.push((r, s.clone())));
        assert_eq!(seen, vec![(Role::System, "rules".into()), (Role::User, "q".into()), (Role::Tool, "result".into())]);
        assert!(Role::Tool.untrusted() && !Role::System.untrusted());
    }

    #[test]
    fn request_validation() {
        let ok = json!({"model": "m", "messages": [{"role": "user", "content": "x"}]});
        assert!(validate_request(Protocol::ChatCompletions, &ok).is_ok());
        assert!(validate_request(Protocol::Messages, &ok).unwrap_err().0.contains("max_tokens"));
        assert!(validate_request(Protocol::ChatCompletions, &json!({"messages": []})).is_err());
        assert!(validate_request(Protocol::ChatCompletions, &json!({"model": "m", "messages": [{}]})).is_err());
        let bad_stream = json!({"model": "m", "messages": [{"role": "user", "content": "x"}], "stream": "yes"});
        assert!(validate_request(Protocol::ChatCompletions, &bad_stream).is_err());
        assert!(validate_request(Protocol::ChatCompletions, &json!([1])).is_err());
        assert_eq!(max_tokens(&json!({"max_completion_tokens": 5, "max_tokens": 9})), Some(5));
    }

    #[test]
    fn responses_are_read_withheld_and_metered() {
        let mut oa = json!({"choices": [{"message": {"role": "assistant", "content": "hi"}, "finish_reason": "stop"}],
                            "usage": {"prompt_tokens": 3, "completion_tokens": 1}});
        assert_eq!(response_text(Protocol::ChatCompletions, &oa), "hi");
        assert_eq!(usage(Protocol::ChatCompletions, &oa), Some((3, 1)));
        withhold_response(Protocol::ChatCompletions, &mut oa, "no");
        assert_eq!(oa["choices"][0]["finish_reason"], "content_filter");
        let mut an = json!({"content": [{"type": "text", "text": "a"}, {"type": "tool_use"}, {"type": "text", "text": "b"}],
                            "usage": {"input_tokens": 4, "output_tokens": 2}});
        assert_eq!(response_text(Protocol::Messages, &an), "ab");
        assert_eq!(usage(Protocol::Messages, &an), Some((4, 2)));
        withhold_response(Protocol::Messages, &mut an, "no");
        assert_eq!(an["stop_reason"], "refusal");
        assert_eq!(error_body(Protocol::Messages, 429, "rate_limited", "slow")["error"]["type"], "rate_limit_error");
        assert_eq!(error_body(Protocol::ChatCompletions, 400, "x", "y")["error"]["code"], "x");
    }
}
