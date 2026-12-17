// Author: Animesh Kumar Dubey

//! Shared plumbing for the model adapters: the HTTP client and error type.

use std::time::Duration;

/// Error from an embedding or generation call.
#[derive(Debug, thiserror::Error)]
pub enum ModelError {
    /// The provider answered with a non-success status.
    #[error("provider returned HTTP {status}: {message}")]
    Status {
        /// HTTP status code.
        status: u16,
        /// Error message from the body (shortened).
        message: String,
    },
    /// Connection failure or timeout.
    #[error("request to the provider failed: {0}")]
    Transport(String),
    /// The response could not be parsed.
    #[error("could not decode the provider response: {0}")]
    Decode(String),
}

impl ModelError {
    /// Maps a reqwest error.
    pub fn from_reqwest(e: reqwest::Error) -> Self {
        ModelError::Transport(e.to_string())
    }

    /// Whether retrying might help (timeouts, 429 and 5xx).
    pub fn is_retryable(&self) -> bool {
        match self {
            ModelError::Status { status, .. } => *status == 429 || *status >= 500,
            ModelError::Transport(_) => true,
            ModelError::Decode(_) => false,
        }
    }
}

/// HTTP client plus base URL for one provider.
#[derive(Debug, Clone)]
pub struct ModelHttp {
    /// Shared reqwest client (rustls, timeouts set).
    pub client: reqwest::Client,
    /// Base URL without a trailing slash, e.g. `https://api.openai.com/v1`.
    pub base_url: String,
}

impl ModelHttp {
    /// Builds a client with the given request timeout.
    pub fn new(base_url: &str, timeout: Duration) -> Result<Self, ModelError> {
        let client = reqwest::Client::builder()
            .timeout(timeout)
            .connect_timeout(Duration::from_secs(10))
            .user_agent(concat!("vector-search-engine/", env!("CARGO_PKG_VERSION")))
            .build()
            .map_err(|e| ModelError::Transport(e.to_string()))?;
        Ok(Self { client, base_url: base_url.trim_end_matches('/').to_string() })
    }
}

/// Turns a non-success response into [`ModelError::Status`] with the provider's message.
pub async fn check_status(resp: reqwest::Response) -> Result<reqwest::Response, ModelError> {
    let status = resp.status();
    if status.is_success() {
        return Ok(resp);
    }
    let body = resp.text().await.unwrap_or_default();
    let message = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.pointer("/error/message").and_then(|m| m.as_str()).map(str::to_string))
        .unwrap_or_else(|| body.chars().take(300).collect());
    Err(ModelError::Status { status: status.as_u16(), message })
}
