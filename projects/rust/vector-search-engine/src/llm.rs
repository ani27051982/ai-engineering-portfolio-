// Author: Animesh Kumar Dubey

//! Answer generators: a deterministic extractive stand-in, and OpenAI Chat Completions
//! and Anthropic Messages adapters over plain HTTP.
//!
//! Every generator returns plain text. Nothing acts on it before [`crate::rag`] has
//! parsed it and checked every citation against the retrieved sources.

use std::collections::HashSet;

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use crate::models::{ModelError, ModelHttp, check_status};
use crate::rag::REFUSAL;
use crate::text::{split_sentences, tokenize};

/// A numbered source passage given to the generator.
#[derive(Debug, Clone, PartialEq)]
pub struct SourcePassage {
    /// Citation number, from 1.
    pub n: usize,
    /// Document title (or id).
    pub title: String,
    /// Passage text.
    pub text: String,
}

/// Everything a generator needs for one answer.
#[derive(Debug, Clone)]
pub struct GenerationRequest {
    /// The user's question.
    pub question: String,
    /// The numbered sources, in rank order.
    pub sources: Vec<SourcePassage>,
    /// System prompt (grounding and citation rules).
    pub system: String,
    /// User prompt (sources plus question).
    pub prompt: String,
    /// Token limit of the answer.
    pub max_tokens: u32,
}

/// Produces an answer text from a grounded prompt.
#[async_trait]
pub trait Generator: Send + Sync {
    /// Name reported with every answer, e.g. `extractive-stand-in`.
    fn name(&self) -> &str;
    /// Generates the answer text.
    async fn generate(&self, req: &GenerationRequest) -> Result<String, ModelError>;
}

/// **Stand-in, not a language model.** Picks the one or two sentences from the top
/// three sources that cover the most question terms and returns them verbatim, each
/// followed by its source number. It never paraphrases or combines facts. When no
/// sentence covers at least half of the question terms it answers with the refusal text.
#[derive(Debug, Clone, Default)]
pub struct ExtractiveAnswerer;

impl ExtractiveAnswerer {
    fn answer(req: &GenerationRequest) -> String {
        let q: HashSet<String> = tokenize(&req.question).into_iter().collect();
        if q.is_empty() {
            return REFUSAL.to_string();
        }
        let mut scored: Vec<(f64, usize, usize, String)> = Vec::new();
        for src in req.sources.iter().take(3) {
            for (pos, sentence) in split_sentences(&src.text).into_iter().enumerate() {
                let terms: HashSet<String> = tokenize(&sentence).into_iter().collect();
                let covered = q.iter().filter(|t| terms.contains(*t)).count();
                let score = covered as f64 / q.len() as f64;
                if score > 0.0 {
                    scored.push((score, src.n, pos, sentence));
                }
            }
        }
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
        let Some(best) = scored.first().cloned() else {
            return REFUSAL.to_string();
        };
        if best.0 < 0.5 {
            return REFUSAL.to_string();
        }
        let mut picked = vec![best.clone()];
        // A second sentence only if it adds question terms the first did not cover.
        let first_terms: HashSet<String> = tokenize(&best.3).into_iter().collect();
        if let Some(second) = scored.iter().skip(1).find(|s| {
            let t: HashSet<String> = tokenize(&s.3).into_iter().collect();
            q.iter().any(|w| t.contains(w) && !first_terms.contains(w)) && s.0 >= 0.34
        }) {
            picked.push(second.clone());
        }
        picked
            .into_iter()
            .map(|(_, n, _, s)| {
                let body = s.trim_end_matches(['.', '!', '?']);
                format!("{body} [{n}].")
            })
            .collect::<Vec<_>>()
            .join(" ")
    }
}

#[async_trait]
impl Generator for ExtractiveAnswerer {
    fn name(&self) -> &str {
        "extractive-stand-in"
    }
    async fn generate(&self, req: &GenerationRequest) -> Result<String, ModelError> {
        Ok(Self::answer(req))
    }
}

/// OpenAI Chat Completions (`POST {base}/chat/completions`).
#[derive(Debug, Clone)]
pub struct OpenAiChat {
    http: ModelHttp,
    api_key: String,
    model: String,
    name: String,
}

impl OpenAiChat {
    /// Creates the adapter for a model such as `gpt-4o-mini`.
    pub fn new(http: ModelHttp, api_key: String, model: String) -> Self {
        let name = format!("openai:{model}");
        Self { http, api_key, model, name }
    }
}

#[derive(Deserialize)]
struct ChatResponse {
    choices: Vec<ChatChoice>,
}
#[derive(Deserialize)]
struct ChatChoice {
    message: ChatMessage,
}
#[derive(Deserialize)]
struct ChatMessage {
    content: Option<String>,
}

#[async_trait]
impl Generator for OpenAiChat {
    fn name(&self) -> &str {
        &self.name
    }
    async fn generate(&self, req: &GenerationRequest) -> Result<String, ModelError> {
        let resp = self
            .http
            .client
            .post(format!("{}/chat/completions", self.http.base_url))
            .bearer_auth(&self.api_key)
            .json(&json!({
                "model": self.model,
                "max_tokens": req.max_tokens,
                "temperature": 0,
                "messages": [
                    {"role": "system", "content": req.system},
                    {"role": "user", "content": req.prompt}
                ]
            }))
            .send()
            .await
            .map_err(ModelError::from_reqwest)?;
        let body: ChatResponse =
            check_status(resp).await?.json().await.map_err(|e| ModelError::Decode(e.to_string()))?;
        body.choices
            .into_iter()
            .next()
            .and_then(|c| c.message.content)
            .ok_or_else(|| ModelError::Decode("no message content in the response".into()))
    }
}

/// Anthropic Messages API (`POST {base}/v1/messages`), API version `2026-10-21`.
#[derive(Debug, Clone)]
pub struct AnthropicMessages {
    http: ModelHttp,
    api_key: String,
    model: String,
    name: String,
}

/// Tokens allowed on top of the answer for the model's thinking. Current models think
/// before they answer unless told otherwise, and `max_tokens` limits both together; with
/// the answer's limit alone the reply could be cut off before its first word.
pub const ANTHROPIC_THINKING_TOKENS: u32 = 8_000;

/// Value of the `anthropic-version` header sent with every request.
pub const ANTHROPIC_VERSION: &str = "2026-10-21";

impl AnthropicMessages {
    /// Creates the adapter for a model such as `claude-sonnet-5-5`.
    pub fn new(http: ModelHttp, api_key: String, model: String) -> Self {
        let name = format!("anthropic:{model}");
        Self { http, api_key, model, name }
    }
}

#[derive(Deserialize)]
struct MessagesResponse {
    content: Vec<ContentBlock>,
    #[serde(default)]
    stop_reason: Option<String>,
}
#[derive(Deserialize)]
struct ContentBlock {
    #[serde(rename = "type")]
    kind: String,
    #[serde(default)]
    text: Option<String>,
}

#[async_trait]
impl Generator for AnthropicMessages {
    fn name(&self) -> &str {
        &self.name
    }
    async fn generate(&self, req: &GenerationRequest) -> Result<String, ModelError> {
        // API version 2026-10-21 rejects temperature/top_p/top_k, so none are sent.
        let resp = self
            .http
            .client
            .post(format!("{}/v1/messages", self.http.base_url))
            .header("x-api-key", &self.api_key)
            .header("anthropic-version", ANTHROPIC_VERSION)
            .json(&json!({
                "model": self.model,
                "max_tokens": req.max_tokens.saturating_add(ANTHROPIC_THINKING_TOKENS),
                "system": req.system,
                "messages": [{"role": "user", "content": req.prompt}]
            }))
            .send()
            .await
            .map_err(ModelError::from_reqwest)?;
        let body: MessagesResponse =
            check_status(resp).await?.json().await.map_err(|e| ModelError::Decode(e.to_string()))?;
        if body.stop_reason.as_deref() == Some("refusal") {
            // The model declined; treat it as a refusal of the question, not an error.
            return Ok(REFUSAL.to_string());
        }
        let text: String =
            body.content.into_iter().filter(|b| b.kind == "text").filter_map(|b| b.text).collect::<Vec<_>>().join("");
        if text.trim().is_empty() {
            let stop = body.stop_reason.as_deref().unwrap_or("unknown");
            return Err(ModelError::Decode(format!("no text in the response (stop reason {stop})")));
        }
        Ok(text)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(question: &str, sources: &[&str]) -> GenerationRequest {
        GenerationRequest {
            question: question.into(),
            sources: sources
                .iter()
                .enumerate()
                .map(|(i, t)| SourcePassage { n: i + 1, title: format!("Doc {i}"), text: t.to_string() })
                .collect(),
            system: String::new(),
            prompt: String::new(),
            max_tokens: 100,
        }
    }

    #[test]
    fn extractive_picks_best_covering_sentence_with_citation() {
        let r = req(
            "How often are signing keys rotated?",
            &["Unrelated sentence about lunch. Signing keys are rotated every 90 days.", "Keys are stored in a vault."],
        );
        assert_eq!(ExtractiveAnswerer::answer(&r), "Signing keys are rotated every 90 days [1].");
    }

    #[test]
    fn extractive_refuses_when_coverage_is_low() {
        let r = req("What is the dog policy for the Denver office?", &["The office is open from 8 to 6."]);
        assert_eq!(ExtractiveAnswerer::answer(&r), REFUSAL);
        assert_eq!(ExtractiveAnswerer::answer(&req("the of", &["x"])), REFUSAL);
    }

    #[test]
    fn extractive_adds_second_sentence_only_for_new_terms() {
        let r = req(
            "What is the retention period and the replication factor?",
            &["The default retention period is 7 days.", "The replication factor is 3 in every region."],
        );
        let a = ExtractiveAnswerer::answer(&r);
        assert!(a.contains("[1]") && a.contains("[2]"), "{a}");
    }
}
