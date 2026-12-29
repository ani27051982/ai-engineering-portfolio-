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

/// Longest model name; the audit record's schema allows no more.
pub const MAX_MODEL_CHARS: usize = 256;

/// Largest `max_tokens` and `n` accepted: far above any model's limit, and low enough that
/// their product cannot overflow the budget arithmetic.
const MAX_OUTPUT_TOKENS: u64 = 10_000_000;
const MAX_CHOICES: u64 = 128;

/// Checks the shape the proxy relies on.
pub fn validate_request(protocol: Protocol, body: &Value) -> Result<(), BadRequest> {
    let obj = body.as_object().ok_or_else(|| BadRequest("the body must be a JSON object".into()))?;
    match obj.get("model") {
        Some(Value::String(m)) if m.chars().count() > MAX_MODEL_CHARS || m.contains(char::is_control) => {
            return Err(BadRequest(format!("model must be at most {MAX_MODEL_CHARS} printable characters")));
        }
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
    for (name, limit) in
        [("max_tokens", MAX_OUTPUT_TOKENS), ("max_completion_tokens", MAX_OUTPUT_TOKENS), ("n", MAX_CHOICES)]
    {
        match obj.get(name) {
            None | Some(Value::Null) => {}
            Some(v) if v.as_u64().is_some_and(|n| n <= limit) => {}
            Some(_) => return Err(BadRequest(format!("{name} must be a whole number up to {limit}"))),
        }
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
    ["max_completion_tokens", "max_tokens"].iter().find_map(|name| body.get(name).and_then(Value::as_u64))
}

/// How many replies the request asks for (OpenAI's `n`).
pub fn choices(protocol: Protocol, body: &Value) -> u64 {
    match protocol {
        Protocol::ChatCompletions => body.get("n").and_then(Value::as_u64).unwrap_or(1).max(1),
        Protocol::Messages => 1,
    }
}

/// One text of a request.
#[derive(Debug)]
pub struct RequestText<'a> {
    /// Who wrote it.
    pub role: Role,
    /// Texts with the same number stand next to each other and are read as one by the
    /// provider: the parts of a message, of neighbouring user messages, or of a tool result.
    pub group: usize,
    /// A name or identifier (`user`, `name`, `metadata`), not text for the model.
    pub label: bool,
    /// The text, to be rewritten in place.
    pub text: &'a mut String,
}

/// Collects the texts of a request in the order the provider reads them.
#[derive(Default)]
struct Collector<'a> {
    texts: Vec<RequestText<'a>>,
    group: usize,
    /// The last group number given out.
    last: usize,
}

impl<'a> Collector<'a> {
    fn next_group(&mut self) {
        self.last += 1;
        self.group = self.last;
    }

    /// Collects with `f` in a group of its own, then goes on with the present one.
    fn aside(&mut self, f: impl FnOnce(&mut Self)) {
        let group = self.group;
        self.next_group();
        f(self);
        self.group = group;
    }

    fn text(&mut self, role: Role, v: Option<&'a mut Value>) {
        if let Some(Value::String(text)) = v {
            self.texts.push(RequestText { role, group: self.group, label: false, text });
        }
    }

    fn label(&mut self, role: Role, v: &'a mut Value) {
        self.aside(|c| {
            if let Value::String(text) = v {
                c.texts.push(RequestText { role, group: c.group, label: true, text });
            }
        });
    }

    /// A message's content: a string, a part or an array of parts.
    fn content(&mut self, role: Role, content: &'a mut Value) {
        match content {
            Value::Array(parts) => parts.iter_mut().for_each(|p| self.part(role, p)),
            _ => self.part(role, content),
        }
    }

    /// One part: a string, or an object whose type says where its text is. A part of a type
    /// this service does not know is read by the usual names of its fields.
    fn part(&mut self, role: Role, part: &'a mut Value) {
        if part.is_string() {
            return self.text(role, Some(part));
        }
        let kind = part.get("type").and_then(Value::as_str).unwrap_or_default().to_string();
        #[rustfmt::skip]
        let names = ["text", "refusal", "title", "context", "content", "lines", "stdout", "stderr", "error_message",
                     "source", "citations"];
        let [mut text, refusal, title, context, content, lines, stdout, stderr, error, source, citations] =
            fields(part, names);
        match kind.as_str() {
            "text" | "input_text" | "output_text" => {
                self.text(role, text);
                return self.citations(citations);
            }
            "refusal" => return self.text(role, refusal),
            "" => self.text(role, text.take()), // some compatible servers leave the type out
            _ => {}
        }
        // Images and files have a source too, but no text in it.
        let source = source.filter(|s| match s {
            Value::String(_) => true,
            _ => matches!(s.get("type").and_then(Value::as_str), Some("text" | "content")),
        });
        let (words, nested, output) = ([title, context, text], [content, lines], [stdout, stderr, error]);
        if words.iter().chain(&nested).chain(&output).chain([&source]).all(Option::is_none) {
            return;
        }
        // Documents and the results of tools are written by neither the application nor the
        // user: a group of its own.
        self.next_group();
        words.into_iter().for_each(|w| self.text(Role::Tool, w));
        nested.into_iter().flatten().for_each(|c| self.content(Role::Tool, c));
        output.into_iter().for_each(|o| self.text(Role::Tool, o));
        match source {
            Some(name @ Value::String(_)) => self.label(Role::Tool, name),
            Some(source) => {
                let [data, content] = fields(source, ["data", "content"]);
                self.text(Role::Tool, data);
                content.into_iter().for_each(|c| self.content(Role::Tool, c));
            }
            None => {}
        }
        self.next_group();
    }

    /// The passages that a text block cites: from documents and web pages, not the writer's own.
    fn citations(&mut self, citations: Option<&'a mut Value>) {
        for c in citations.and_then(Value::as_array_mut).into_iter().flatten() {
            self.aside(|this| this.citation(c));
        }
    }

    fn citation(&mut self, citation: &'a mut Value) {
        fields(citation, ["cited_text", "title", "document_title"]).into_iter().for_each(|t| self.text(Role::Tool, t));
    }
}

/// The values of `names` in an object, in that order.
fn fields<'a, const N: usize>(v: &'a mut Value, names: [&str; N]) -> [Option<&'a mut Value>; N] {
    let mut out = [const { None }; N];
    if let Value::Object(o) = v {
        for (k, v) in o {
            if let Some(i) = names.iter().position(|n| n == k) {
                out[i] = Some(v);
            }
        }
    }
    out
}

/// Every text of a request: the system prompt, message contents with their text parts,
/// the results of tools of every kind, documents and search results sent as text, cited
/// passages, a predicted output, and the names and identifiers around them. Images, files, tool definitions, tool-call
/// arguments and signed thinking blocks are not text this proxy can rewrite.
pub fn request_texts(protocol: Protocol, body: &mut Value) -> Vec<RequestText<'_>> {
    let mut c = Collector::default();
    let names = ["system", "messages", "prediction", "user", "safety_identifier", "metadata"];
    let [system, messages, prediction, user, safety, metadata] = fields(body, names);
    if let (Protocol::Messages, Some(system)) = (protocol, system) {
        c.content(Role::System, system);
    }
    let mut previous = None;
    for m in messages.and_then(Value::as_array_mut).into_iter().flatten() {
        let role = Role::parse(m.get("role").and_then(Value::as_str).unwrap_or("user"));
        // Providers read neighbouring user messages as one turn.
        if previous != Some(role) || role != Role::User {
            c.next_group();
        }
        previous = Some(role);
        let [content, refusal, name] = fields(m, ["content", "refusal", "name"]);
        content.into_iter().for_each(|content| c.content(role, content));
        c.text(role, refusal);
        name.into_iter().for_each(|name| c.label(role, name));
    }
    c.next_group();
    if let Some(p) = prediction.and_then(|p| p.get_mut("content")) {
        c.content(Role::Assistant, p);
    }
    for v in [user, safety].into_iter().flatten() {
        c.label(Role::System, v);
    }
    if let Some(Value::Object(m)) = metadata {
        for v in m.values_mut() {
            c.label(Role::System, v);
        }
    }
    c.texts
}

/// Calls `f` with every text for the model (see [`request_texts`]), in order, allowing it
/// to be rewritten.
pub fn for_each_request_text(protocol: Protocol, body: &mut Value, f: &mut dyn FnMut(Role, &mut String)) {
    for t in request_texts(protocol, body).into_iter().filter(|t| !t.label) {
        f(t.role, t.text);
    }
}

/// Number of messages (for the token estimate's framing overhead).
pub fn message_count(body: &Value) -> usize {
    body.get("messages").and_then(Value::as_array).map_or(0, Vec::len)
}

/// Which text of a reply.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ReplyField {
    /// The answer.
    Answer,
    /// OpenAI's `refusal`.
    Refusal,
    /// `reasoning_content` of OpenAI-compatible servers.
    ReasoningContent,
    /// `reasoning` of OpenAI-compatible servers.
    Reasoning,
    /// An Anthropic thinking block. It is signed, so it is passed on unchanged or withheld,
    /// never edited.
    Thinking,
    /// The result of a tool that the provider ran, or a passage cited from a source.
    Quoted,
}

/// The text fields of an OpenAI message or delta.
pub const OPENAI_FIELDS: [(ReplyField, &str); 4] = [
    (ReplyField::Answer, "content"),
    (ReplyField::Refusal, "refusal"),
    (ReplyField::ReasoningContent, "reasoning_content"),
    (ReplyField::Reasoning, "reasoning"),
];

/// Calls `f` with every text of a non-streamed reply, allowing it to be rewritten.
pub fn for_each_response_text(protocol: Protocol, body: &mut Value, f: &mut dyn FnMut(ReplyField, &mut String)) {
    match protocol {
        Protocol::ChatCompletions => {
            for c in body.get_mut("choices").and_then(Value::as_array_mut).into_iter().flatten() {
                for (field, name) in OPENAI_FIELDS {
                    if let Some(Value::String(s)) = c.get_mut("message").and_then(|m| m.get_mut(name)) {
                        f(field, s);
                    }
                }
            }
        }
        Protocol::Messages => {
            for b in body.get_mut("content").and_then(Value::as_array_mut).into_iter().flatten() {
                let own = match b.get("type").and_then(Value::as_str) {
                    Some("text") => Some((ReplyField::Answer, "text")),
                    Some("thinking") => Some((ReplyField::Thinking, "thinking")),
                    _ => None,
                };
                if let Some((field, Value::String(s))) = own.and_then(|(field, name)| Some((field, b.get_mut(name)?))) {
                    f(field, s);
                }
                quoted_texts(b).into_iter().for_each(|s| f(ReplyField::Quoted, s));
            }
        }
    }
}

/// The texts of an Anthropic reply block that the model did not write: the result of a tool
/// that the provider ran, and the passages a text cites.
pub fn quoted_texts(block: &mut Value) -> Vec<&mut String> {
    let mut c = Collector::default();
    if block.get("type").and_then(Value::as_str) == Some("text") {
        c.citations(block.get_mut("citations"));
    } else {
        c.part(Role::Tool, block);
    }
    c.texts.into_iter().map(|t| t.text).collect()
}

/// The texts of one citation, which a stream sends by itself.
pub fn citation_texts(citation: &mut Value) -> Vec<&mut String> {
    let mut c = Collector::default();
    c.citation(citation);
    c.texts.into_iter().map(|t| t.text).collect()
}

/// The reply's answer text, concatenated.
pub fn response_text(protocol: Protocol, body: &Value) -> String {
    let mut copy = body.clone();
    let mut out = String::new();
    for_each_response_text(protocol, &mut copy, &mut |field, s| {
        if field == ReplyField::Answer {
            out.push_str(s);
        }
    });
    out
}

/// Puts an Anthropic answer that comes in several text blocks into the first of them.
pub fn join_answer(protocol: Protocol, body: &mut Value) {
    if protocol != Protocol::Messages {
        return;
    }
    let answer = response_text(protocol, body);
    if let Some(Value::Array(blocks)) = body.get_mut("content") {
        let mut first = true;
        blocks.retain_mut(|b| {
            if b.get("type").and_then(Value::as_str) != Some("text") {
                return true;
            }
            if first {
                b["text"] = json!(answer);
            }
            std::mem::take(&mut first)
        });
    }
}

/// Marks a non-streamed reply as withheld: its text becomes `message` and the finish
/// reason says why.
pub fn withhold_response(protocol: Protocol, body: &mut Value, message: &str) {
    match protocol {
        Protocol::ChatCompletions => {
            if let Some(Value::Array(choices)) = body.get_mut("choices") {
                for c in choices {
                    if let Some(m) = c.get_mut("message").and_then(Value::as_object_mut) {
                        for (_, name) in OPENAI_FIELDS {
                            m.remove(name);
                        }
                    }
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

/// Token counts reported by the provider.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Usage {
    /// Prompt tokens, those written to and read from the provider's prompt cache included.
    pub input: u64,
    /// Of these, written to the cache.
    pub cache_write: u64,
    /// Of these, read from the cache.
    pub cache_read: u64,
    /// Reply tokens.
    pub output: u64,
}

impl Usage {
    /// Prompt and reply tokens together.
    pub fn total(&self) -> u64 {
        self.input.saturating_add(self.output)
    }

    /// The sum of two calls.
    pub fn plus(self, other: Self) -> Self {
        Self {
            input: self.input.saturating_add(other.input),
            cache_write: self.cache_write.saturating_add(other.cache_write),
            cache_read: self.cache_read.saturating_add(other.cache_read),
            output: self.output.saturating_add(other.output),
        }
    }
}

/// The prompt side of a `usage` object (`output` stays 0). OpenAI's `prompt_tokens` include
/// cached tokens; Anthropic's `input_tokens` are only the part that was not cached.
pub fn input_usage(protocol: Protocol, usage: &Value) -> Option<Usage> {
    let n = |path: &str| usage.pointer(path).and_then(Value::as_u64);
    match protocol {
        Protocol::ChatCompletions => {
            let input = n("/prompt_tokens")?;
            let cache_read = n("/prompt_tokens_details/cached_tokens").unwrap_or(0).min(input);
            Some(Usage { input, cache_read, ..Usage::default() })
        }
        Protocol::Messages => {
            let cache_write = n("/cache_creation_input_tokens").unwrap_or(0);
            let cache_read = n("/cache_read_input_tokens").unwrap_or(0);
            let input = n("/input_tokens")?.saturating_add(cache_write).saturating_add(cache_read);
            Some(Usage { input, cache_write, cache_read, output: 0 })
        }
    }
}

/// The reply side of a `usage` object.
pub fn output_usage(protocol: Protocol, usage: &Value) -> Option<u64> {
    let name = match protocol {
        Protocol::ChatCompletions => "completion_tokens",
        Protocol::Messages => "output_tokens",
    };
    usage.get(name).and_then(Value::as_u64)
}

/// Token counts of a complete reply.
pub fn usage(protocol: Protocol, body: &Value) -> Option<Usage> {
    let u = body.get("usage")?;
    Some(Usage { output: output_usage(protocol, u)?, ..input_usage(protocol, u)? })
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
    fn documents_search_results_and_labels_are_texts_too() {
        let mut body = json!({
            "model": "m", "max_tokens": 10, "metadata": {"user_id": "u-ana@example.org"},
            "messages": [
                {"role": "user", "content": [
                    {"type": "text", "text": "a"},
                    {"type": "document", "title": "t", "context": "c", "source": {"type": "text", "media_type": "text/plain", "data": "d"}},
                    {"type": "document", "source": {"type": "content", "content": [{"type": "text", "text": "e"}]}},
                    {"type": "document", "source": {"type": "base64", "data": "AAAA"}},
                    {"type": "search_result", "source": "https://example.org/x", "title": "s", "content": [{"type": "text", "text": "r"}]},
                    {"type": "text", "text": "b"}
                ]},
                {"role": "user", "content": "f"},
                {"role": "assistant", "content": "g"},
                {"role": "user", "content": "h"}
            ]
        });
        let texts = request_texts(Protocol::Messages, &mut body);
        let seen: Vec<(Role, bool, &str)> = texts.iter().map(|t| (t.role, t.label, t.text.as_str())).collect();
        use Role::*;
        assert_eq!(
            seen,
            [
                (User, false, "a"),
                (Tool, false, "t"),
                (Tool, false, "c"),
                (Tool, false, "d"),
                (Tool, false, "e"),
                (Tool, false, "s"),
                (Tool, false, "r"),
                (Tool, true, "https://example.org/x"),
                (User, false, "b"),
                (User, false, "f"),
                (Assistant, false, "g"),
                (User, false, "h"),
                (System, true, "u-ana@example.org"),
            ]
        );
        let group = |s: &str| texts.iter().find(|t| t.text == s).unwrap().group;
        assert_eq!((group("t"), group("b")), (group("d"), group("f")), "one document; neighbouring user messages");
        let mut separate = vec![group("a"), group("t"), group("e"), group("s"), group("b"), group("g"), group("h")];
        separate.dedup();
        assert_eq!(separate.len(), 7);

        let mut body = json!({"model": "m", "user": "bo@example.net", "metadata": {"k": "v", "n": 1},
            "prediction": {"type": "content", "content": [{"type": "text", "text": "p"}]},
            "messages": [{"role": "assistant", "refusal": "no", "name": "x", "content": null}]});
        let seen: Vec<_> =
            request_texts(Protocol::ChatCompletions, &mut body).iter().map(|t| (t.label, t.text.clone())).collect();
        let want = [(false, "no"), (true, "x"), (false, "p"), (true, "bo@example.net"), (true, "v")];
        assert_eq!(seen, want.map(|(l, t)| (l, t.to_string())));
    }

    #[test]
    fn the_results_of_tools_and_parts_of_unknown_types_are_texts_too() {
        let content = json!([
            "a",
            {"text": "b"},
            {"type": "output_text", "text": "c"},
            {"type": "mcp_tool_result", "tool_use_id": "t", "content": [{"type": "text", "text": "mcp"}]},
            {"type": "tool_result", "tool_use_id": "t", "content": {"type": "text", "text": "object"}},
            {"type": "web_fetch_tool_result", "tool_use_id": "t", "content": {"type": "web_fetch_result", "url": "u",
                "content": {"type": "document", "title": "page", "source": {"type": "text", "data": "fetched"}}}},
            {"type": "web_search_tool_result", "content": [{"type": "web_search_result", "title": "hit", "encrypted_content": "E"}]},
            {"type": "code_execution_tool_result", "content": {"type": "code_execution_result", "stdout": "out", "stderr": "err"}},
            {"type": "text_editor_code_execution_tool_result", "content": {"type": "x", "lines": ["one", "two"]}},
            {"type": "text", "text": "d", "citations": [{"type": "char_location", "cited_text": "cited", "document_title": "doc"}]},
            {"type": "tool_use", "id": "t", "name": "n", "input": {"text": "argument"}},
            {"type": "image", "source": {"type": "base64", "data": "AAAA"}},
            {"type": "text", "text": "e"},
            {"type": "thinking", "thinking": "signed", "signature": "s"}
        ]);
        let mut body = json!({"model": "m", "messages": [{"role": "assistant", "content": content}]});
        let texts = request_texts(Protocol::Messages, &mut body);
        let of = |role| texts.iter().filter(|t| t.role == role).map(|t| t.text.as_str()).collect::<Vec<_>>();
        assert_eq!(of(Role::Assistant), ["a", "b", "c", "d", "e"]);
        let tools = ["mcp", "object", "page", "fetched", "hit", "out", "err", "one", "two", "cited", "doc"];
        assert_eq!(of(Role::Tool), tools);
        let group = |s: &str| texts.iter().find(|t| t.text == s).unwrap().group;
        assert_eq!((group("a"), group("a"), group("d")), (group("b"), group("c"), group("e")), "read as one text");
        assert!(group("c") != group("mcp") && group("mcp") != group("object") && group("cited") != group("d"));

        let mut reply = json!({"content": content});
        let mut seen = vec![];
        for_each_response_text(Protocol::Messages, &mut reply, &mut |field, s| seen.push((field, s.clone())));
        let of = |field| seen.iter().filter(|(f, _)| *f == field).map(|(_, t)| t.as_str()).collect::<Vec<_>>();
        assert_eq!((of(ReplyField::Answer), of(ReplyField::Thinking)), (vec!["d", "e"], vec!["signed"]));
        assert!(tools.iter().all(|t| of(ReplyField::Quoted).contains(t)), "{seen:?}");
        assert!(!seen.iter().any(|(_, t)| ["argument", "AAAA", "E"].contains(&t.as_str())));
    }

    #[test]
    fn names_of_neighbouring_messages_are_separate() {
        let mut body = json!({"model": "m", "messages": [
            {"role": "user", "name": "1234", "content": "a"}, {"role": "user", "name": "ana@example.org", "content": "b"}]});
        let texts = request_texts(Protocol::ChatCompletions, &mut body);
        let groups: Vec<usize> = texts.iter().map(|t| t.group).collect();
        assert_eq!(groups[0], groups[2], "one turn");
        assert!(groups[1] != groups[3] && groups[1] != groups[0]);
    }

    #[test]
    fn cached_prompt_tokens_count_as_input() {
        let body = json!({"usage": {"input_tokens": 3, "cache_creation_input_tokens": 7000,
                                    "cache_read_input_tokens": 50000, "output_tokens": 2}});
        let want = Usage { input: 57_003, cache_write: 7000, cache_read: 50_000, output: 2 };
        assert_eq!(usage(Protocol::Messages, &body), Some(want));
        let body = json!({"usage": {"prompt_tokens": 100, "completion_tokens": 1,
                                    "prompt_tokens_details": {"cached_tokens": 80}}});
        let want = Usage { input: 100, cache_write: 0, cache_read: 80, output: 1 };
        assert_eq!(usage(Protocol::ChatCompletions, &body), Some(want));
        assert_eq!(want.plus(want).total(), 202);
    }

    #[test]
    fn names_and_limits_the_audit_and_the_budget_cannot_hold_are_refused() {
        let with = |k: &str, v: Value| {
            let mut b = json!({"model": "m", "messages": [{"role": "user", "content": "x"}]});
            b[k] = v;
            validate_request(Protocol::ChatCompletions, &b)
        };
        assert!(with("model", json!("m".repeat(256))).is_ok());
        assert!(with("model", json!("m".repeat(257))).is_err());
        assert!(with("model", json!("gpt\u{0}")).is_err());
        assert!(with("max_tokens", json!(u64::MAX)).is_err());
        assert!(with("max_tokens", json!(-1)).is_err());
        assert!(with("n", json!(1_000_000)).is_err());
        assert!(with("max_completion_tokens", Value::Null).is_ok());
        assert_eq!(max_tokens(&json!({"max_completion_tokens": null, "max_tokens": 9})), Some(9));
        assert_eq!(choices(Protocol::ChatCompletions, &json!({"n": 3})), 3);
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
        assert_eq!(usage(Protocol::ChatCompletions, &oa), Some(Usage { input: 3, output: 1, ..Usage::default() }));
        withhold_response(Protocol::ChatCompletions, &mut oa, "no");
        assert_eq!(oa["choices"][0]["finish_reason"], "content_filter");
        let mut an = json!({"content": [{"type": "text", "text": "a"}, {"type": "tool_use"}, {"type": "text", "text": "b"}],
                            "usage": {"input_tokens": 4, "output_tokens": 2}});
        assert_eq!(response_text(Protocol::Messages, &an), "ab");
        assert_eq!(usage(Protocol::Messages, &an), Some(Usage { input: 4, output: 2, ..Usage::default() }));
        withhold_response(Protocol::Messages, &mut an, "no");
        assert_eq!(an["stop_reason"], "refusal");
        assert_eq!(error_body(Protocol::Messages, 429, "rate_limited", "slow")["error"]["type"], "rate_limit_error");
        assert_eq!(error_body(Protocol::ChatCompletions, 400, "x", "y")["error"]["code"], "x");
    }
}
