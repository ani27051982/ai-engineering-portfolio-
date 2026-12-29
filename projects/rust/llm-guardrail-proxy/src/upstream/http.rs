// Author: Animesh Kumar Dubey

//! OpenAI and Anthropic over plain HTTP (reqwest with rustls, no vendor SDK). The
//! provider key comes from the environment variable the policy file names and is never
//! taken from the caller. Streamed calls wait at most `first_byte_timeout_ms` for the
//! response headers and for each next chunk; non-streamed calls at most `timeout_ms`.

use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use serde_json::Value;

use super::{ByteStream, Upstream, UpstreamError, UpstreamReply};
use crate::policy::{UpstreamKind, UpstreamSpec};
use crate::protocol::{self, Protocol};

/// Anthropic API version header value.
pub const ANTHROPIC_VERSION: &str = "2023-06-01";

/// An HTTP provider.
pub struct HttpUpstream {
    spec: UpstreamSpec,
    /// `None`: no key variable named; `Some(None)`: named but unset (unavailable).
    key: Option<Option<String>>,
    client: reqwest::Client,
}

impl HttpUpstream {
    /// Creates the adapter with its own connection pool (and connect timeout).
    pub fn new(spec: UpstreamSpec, key: Option<Option<String>>) -> Self {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(spec.connect_timeout_ms))
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
            .expect("reqwest client");
        Self { spec, key, client }
    }

    fn base_url(&self) -> String {
        let default = match self.spec.kind {
            UpstreamKind::Anthropic => "https://api.anthropic.com",
            _ => "https://api.openai.com/v1",
        };
        self.spec.base_url.clone().unwrap_or_else(|| default.to_string()).trim_end_matches('/').to_string()
    }

    fn request(&self, body: &Value) -> reqwest::RequestBuilder {
        let key = self.key.clone().flatten();
        let req = match self.spec.kind {
            UpstreamKind::Anthropic => {
                let r = self
                    .client
                    .post(format!("{}/v1/messages", self.base_url()))
                    .header("anthropic-version", ANTHROPIC_VERSION);
                match key {
                    Some(k) => r.header("x-api-key", k),
                    None => r,
                }
            }
            _ => {
                let r = self.client.post(format!("{}/chat/completions", self.base_url()));
                match key {
                    Some(k) => r.bearer_auth(k),
                    None => r,
                }
            }
        };
        req.json(body)
    }
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<f64>().ok())
        .and_then(|s| Duration::try_from_secs_f64(s).ok())
}

fn map_send_error(e: reqwest::Error) -> UpstreamError {
    if e.is_timeout() { UpstreamError::timeout(e.to_string()) } else { UpstreamError::connect(e.to_string()) }
}

/// Reads an error body, for at most `limit`, and classifies it: retryable statuses become
/// errors, other client errors are returned as JSON for the caller. A 401, 402 or 403 is
/// about this proxy's key or account, not about the caller's: it is an error too, without
/// the provider's text (which can quote part of the key). The exception is OpenAI's 403 for a
/// model the account may not use: the caller chose the model, so it is told.
async fn error_or_passthrough(resp: reqwest::Response, limit: Duration) -> Result<UpstreamReply, UpstreamError> {
    let status = resp.status().as_u16();
    if matches!(status, 401..=403) {
        let bytes = tokio::time::timeout(limit, resp.bytes()).await.ok().and_then(Result::ok).unwrap_or_default();
        let answer: Value = serde_json::from_slice(&bytes).unwrap_or_default();
        if status == 403 && answer.pointer("/error/code").and_then(Value::as_str) == Some("model_not_found") {
            let message = "the provider does not offer this model to the proxy's account";
            let body = protocol::error_body(Protocol::ChatCompletions, status, "model_not_found", message);
            return Ok(UpstreamReply::Json { status, body });
        }
        return Err(UpstreamError::status(
            status,
            format!("the provider refused the proxy's own key ({status})"),
            None,
        ));
    }
    let after = retry_after(resp.headers());
    let bytes = tokio::time::timeout(limit, resp.bytes()).await.ok().and_then(Result::ok).unwrap_or_default();
    let err =
        UpstreamError::status(status, String::from_utf8_lossy(&bytes[..bytes.len().min(512)]).into_owned(), after);
    if err.retryable {
        return Err(err);
    }
    let body = serde_json::from_slice(&bytes).unwrap_or_else(|_| {
        serde_json::json!({"error": {"message": String::from_utf8_lossy(&bytes[..bytes.len().min(512)]), "type": "upstream_error"}})
    });
    Ok(UpstreamReply::Json { status, body })
}

#[async_trait]
impl Upstream for HttpUpstream {
    fn spec(&self) -> &UpstreamSpec {
        &self.spec
    }

    fn available(&self) -> bool {
        !matches!(self.key, Some(None))
    }

    fn supports(&self, protocol: Protocol) -> bool {
        match self.spec.kind {
            UpstreamKind::Openai => protocol == Protocol::ChatCompletions,
            UpstreamKind::Anthropic => protocol == Protocol::Messages,
            UpstreamKind::Standin => true,
        }
    }

    async fn send(&self, _protocol: Protocol, body: &Value, stream: bool) -> Result<UpstreamReply, UpstreamError> {
        if !stream {
            let total = Duration::from_millis(self.spec.timeout_ms);
            let resp = tokio::time::timeout(total, self.request(body).timeout(total).send())
                .await
                .map_err(|_| UpstreamError::timeout(format!("no response within {} ms", self.spec.timeout_ms)))?
                .map_err(map_send_error)?;
            if !resp.status().is_success() {
                return error_or_passthrough(resp, total).await;
            }
            let status = resp.status().as_u16();
            let bytes = tokio::time::timeout(total, resp.bytes())
                .await
                .map_err(|_| UpstreamError::timeout("reading the response body timed out"))?
                .map_err(map_send_error)?;
            let body: Value = serde_json::from_slice(&bytes)
                .map_err(|e| UpstreamError::protocol(format!("response is not JSON: {e}")))?;
            return Ok(UpstreamReply::Json { status, body });
        }
        let first = Duration::from_millis(self.spec.first_byte_timeout_ms);
        let resp = tokio::time::timeout(first, self.request(body).send())
            .await
            .map_err(|_| {
                UpstreamError::timeout(format!("no response headers within {} ms", self.spec.first_byte_timeout_ms))
            })?
            .map_err(map_send_error)?;
        if !resp.status().is_success() {
            return error_or_passthrough(resp, first).await;
        }
        let ctype =
            resp.headers().get(reqwest::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).unwrap_or("").to_string();
        if !ctype.starts_with("text/event-stream") {
            // Some servers answer a streamed request with JSON (for example an error).
            let bytes = tokio::time::timeout(Duration::from_millis(self.spec.timeout_ms), resp.bytes())
                .await
                .map_err(|_| UpstreamError::timeout("reading the response body timed out"))?
                .map_err(map_send_error)?;
            let body: Value = serde_json::from_slice(&bytes)
                .map_err(|_| UpstreamError::protocol(format!("unexpected content type {ctype:?}")))?;
            return Ok(UpstreamReply::Json { status: 200, body });
        }
        let idle = first;
        let inner = resp.bytes_stream();
        let s: ByteStream = Box::pin(futures::stream::unfold(Some(inner), move |state| async move {
            let mut inner = state?;
            match tokio::time::timeout(idle, inner.next()).await {
                Err(_) => Some((Err(UpstreamError::timeout("stream stalled")), None)),
                Ok(None) => None,
                Ok(Some(Ok(b))) => Some((Ok(b), Some(inner))),
                Ok(Some(Err(e))) => Some((Err(map_send_error(e)), None)),
            }
        }));
        Ok(UpstreamReply::Stream(s))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use wiremock::matchers::{body_partial_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    fn spec(kind: &str, url: &str) -> UpstreamSpec {
        serde_yaml::from_str(&format!(
            "{{id: t, kind: {kind}, base_url: '{url}', timeout_ms: 2000, first_byte_timeout_ms: 500}}"
        ))
        .unwrap()
    }

    #[tokio::test]
    async fn openai_sends_the_bearer_key_and_returns_json() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/chat/completions"))
            .and(header("authorization", "Bearer test-key"))
            .and(body_partial_json(serde_json::json!({"model": "gpt-4o-mini"})))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({"choices": []})))
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("openai", &format!("{}/v1", server.uri())), Some(Some("test-key".into())));
        let reply =
            up.send(Protocol::ChatCompletions, &serde_json::json!({"model": "gpt-4o-mini"}), false).await.unwrap();
        assert!(matches!(reply, UpstreamReply::Json { status: 200, .. }));
        assert!(up.available() && up.supports(Protocol::ChatCompletions) && !up.supports(Protocol::Messages));
    }

    #[tokio::test]
    async fn anthropic_uses_its_headers_and_streams() {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/messages"))
            .and(header("x-api-key", "k"))
            .and(header("anthropic-version", ANTHROPIC_VERSION))
            .respond_with(
                ResponseTemplate::new(200)
                    .set_body_raw("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n", "text/event-stream"),
            )
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("anthropic", &server.uri()), Some(Some("k".into())));
        let UpstreamReply::Stream(mut s) = up.send(Protocol::Messages, &serde_json::json!({}), true).await.unwrap()
        else {
            panic!("expected a stream")
        };
        let mut all = Vec::new();
        while let Some(chunk) = s.next().await {
            all.extend_from_slice(&chunk.unwrap());
        }
        assert!(String::from_utf8(all).unwrap().contains("message_stop"));
    }

    #[tokio::test]
    async fn retryable_statuses_are_errors_and_client_errors_pass_through() {
        let server = MockServer::start().await;
        Mock::given(path("/v1/chat/completions"))
            .and(body_partial_json(serde_json::json!({"model": "busy"})))
            .respond_with(ResponseTemplate::new(429).insert_header("retry-after", "2").set_body_string("slow down"))
            .mount(&server)
            .await;
        Mock::given(path("/v1/chat/completions"))
            .and(body_partial_json(serde_json::json!({"model": "bad"})))
            .respond_with(
                ResponseTemplate::new(400).set_body_json(serde_json::json!({"error": {"message": "bad param"}})),
            )
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("openai", &format!("{}/v1", server.uri())), None);
        let e = up.send(Protocol::ChatCompletions, &serde_json::json!({"model": "busy"}), false).await.unwrap_err();
        assert_eq!((e.status, e.retryable, e.retry_after), (Some(429), true, Some(Duration::from_secs(2))));
        let r = up.send(Protocol::ChatCompletions, &serde_json::json!({"model": "bad"}), true).await.unwrap();
        match r {
            UpstreamReply::Json { status, body } => {
                assert_eq!(status, 400);
                assert_eq!(body["error"]["message"], "bad param");
            }
            _ => panic!("expected JSON"),
        }
    }

    #[test]
    fn an_absurd_retry_after_is_ignored() {
        let with = |v: &'static str| {
            let mut h = reqwest::header::HeaderMap::new();
            h.insert(reqwest::header::RETRY_AFTER, reqwest::header::HeaderValue::from_static(v));
            retry_after(&h)
        };
        assert_eq!(with("1.5"), Some(Duration::from_millis(1500)));
        for v in ["1e30", "-1", "NaN", "inf", "soon"] {
            assert_eq!(with(v), None, "{v}");
        }
    }

    #[tokio::test]
    async fn a_refused_provider_key_is_not_the_callers_error() {
        let server = MockServer::start().await;
        let text = serde_json::json!({"error": {"message": "Incorrect API key provided: sk-proj-abc***xyz"}});
        Mock::given(path("/v1/chat/completions"))
            .respond_with(ResponseTemplate::new(401).set_body_json(text))
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("openai", &format!("{}/v1", server.uri())), Some(Some("old".into())));
        for stream in [false, true] {
            let e = up.send(Protocol::ChatCompletions, &serde_json::json!({}), stream).await.unwrap_err();
            assert_eq!((e.status, e.retryable), (Some(401), false));
            assert!(!e.message.contains("sk-proj"), "{e}");
        }
    }

    #[tokio::test]
    async fn a_model_the_account_may_not_use_is_the_callers_error() {
        let server = MockServer::start().await;
        let text = "Project `proj_abc` does not have access to model `not-mine`";
        Mock::given(path("/v1/chat/completions"))
            .respond_with(
                ResponseTemplate::new(403)
                    .set_body_json(serde_json::json!({"error": {"message": text, "code": "model_not_found"}})),
            )
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("openai", &format!("{}/v1", server.uri())), Some(Some("k".into())));
        for stream in [false, true] {
            let reply = up.send(Protocol::ChatCompletions, &serde_json::json!({}), stream).await.unwrap();
            let UpstreamReply::Json { status: 403, body } = reply else { panic!("{reply:?}") };
            assert_eq!(body["error"]["code"], "model_not_found");
            assert!(!body.to_string().contains("proj_abc"), "{body}");
        }
    }

    /// A server that answers with headers and the start of a body, and then hangs.
    async fn hanging_server(status: &'static str, content_type: &'static str) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut c, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let _ = c.read(&mut [0u8; 4096]).await;
                    let head =
                        format!("HTTP/1.1 {status}\r\ncontent-type: {content_type}\r\ncontent-length: 100\r\n\r\n{{");
                    let _ = c.write_all(head.as_bytes()).await;
                    tokio::time::sleep(Duration::from_secs(60)).await;
                });
            }
        });
        format!("http://{addr}/v1")
    }

    #[tokio::test]
    async fn a_body_that_never_ends_does_not_block_a_streamed_call() {
        for (status, retryable) in [("503 Service Unavailable", true), ("200 OK", true)] {
            let up = HttpUpstream::new(spec("openai", &hanging_server(status, "application/json").await), None);
            let body = serde_json::json!({});
            let call = up.send(Protocol::ChatCompletions, &body, true);
            let e = tokio::time::timeout(Duration::from_secs(5), call).await.expect("must not hang").unwrap_err();
            assert_eq!(e.retryable, retryable, "{status}: {e}");
        }
    }

    #[tokio::test]
    async fn timeouts_and_connection_errors_are_retryable() {
        let server = MockServer::start().await;
        Mock::given(path("/v1/chat/completions"))
            .respond_with(
                ResponseTemplate::new(200).set_delay(Duration::from_millis(1500)).set_body_json(serde_json::json!({})),
            )
            .mount(&server)
            .await;
        let up = HttpUpstream::new(spec("openai", &format!("{}/v1", server.uri())), None);
        let e = up.send(Protocol::ChatCompletions, &serde_json::json!({}), true).await.unwrap_err();
        assert_eq!(e.kind, "timeout");
        assert!(e.retryable);
        let dead = HttpUpstream::new(spec("openai", "http://127.0.0.1:9/v1"), None);
        let e = dead.send(Protocol::ChatCompletions, &serde_json::json!({}), false).await.unwrap_err();
        assert!(e.retryable, "{e}");
        let unavailable = HttpUpstream::new(spec("openai", "http://x"), Some(None));
        assert!(!unavailable.available());
    }
}
