// Author: Animesh Kumar Dubey

//! HTTP adapter tests against a local mock server (wiremock). No network access and no
//! API keys are needed.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use vse::embed::{Embedder, HashingEmbedder, OpenAiEmbedder};
use vse::engine::{AskRequest, CreateCollection, Engine, EngineSettings, TextDocument};
use vse::events::NoopEvents;
use vse::llm::{
    ANTHROPIC_THINKING_TOKENS, ANTHROPIC_VERSION, AnthropicMessages, GenerationRequest, Generator, OpenAiChat,
    SourcePassage,
};
use vse::metrics::Metrics;
use vse::models::{ModelError, ModelHttp};
use vse::rag::REFUSAL;
use vse::store::MemoryStore;
use wiremock::matchers::{body_partial_json, header, method, path};
use wiremock::{Mock, MockServer, Request, Respond, ResponseTemplate};

fn http(server: &MockServer, suffix: &str) -> ModelHttp {
    ModelHttp::new(&format!("{}{suffix}", server.uri()), Duration::from_secs(5)).unwrap()
}

fn gen_request() -> GenerationRequest {
    GenerationRequest {
        question: "How long are snapshots kept?".into(),
        sources: vec![SourcePassage {
            n: 1,
            title: "Snapshots".into(),
            text: "Snapshots are kept for 35 days.".into(),
        }],
        system: "Answer only from the sources.".into(),
        prompt: "[1] Snapshots are kept for 35 days.\n\nQuestion: How long are snapshots kept?".into(),
        max_tokens: 200,
    }
}

/// Answers `/embeddings` with the hashing stand-in, in reverse order to check sorting.
struct EmbeddingResponder(HashingEmbedder);

impl Respond for EmbeddingResponder {
    fn respond(&self, req: &Request) -> ResponseTemplate {
        let body: Value = serde_json::from_slice(&req.body).unwrap();
        let inputs: Vec<String> = serde_json::from_value(body["input"].clone()).unwrap();
        let mut data: Vec<Value> = inputs
            .iter()
            .enumerate()
            .map(|(i, t)| json!({"object": "embedding", "index": i, "embedding": self.0.embed_one(t)}))
            .collect();
        data.reverse();
        ResponseTemplate::new(200).set_body_json(json!({"object": "list", "data": data, "model": body["model"]}))
    }
}

#[tokio::test]
async fn openai_embeddings_request_shape_and_ordering() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .and(header("authorization", "Bearer sk-test"))
        .and(body_partial_json(json!({"model": "text-embedding-3-small", "dimensions": 16})))
        .respond_with(EmbeddingResponder(HashingEmbedder::new(16)))
        .expect(1)
        .mount(&server)
        .await;
    let e = OpenAiEmbedder::new(http(&server, "/v1"), "sk-test".into(), "text-embedding-3-small".into(), 16);
    assert_eq!(e.name(), "openai:text-embedding-3-small:16");
    let texts = vec!["first text about keys".to_string(), "second text about volumes".to_string()];
    let out = e.embed(&texts).await.unwrap();
    let stand_in = HashingEmbedder::new(16);
    assert_eq!(out[0], stand_in.embed_one(&texts[0]));
    assert_eq!(out[1], stand_in.embed_one(&texts[1]));
}

#[tokio::test]
async fn openai_embeddings_are_batched() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/embeddings"))
        .respond_with(EmbeddingResponder(HashingEmbedder::new(8)))
        .expect(2)
        .mount(&server)
        .await;
    let e = OpenAiEmbedder::new(http(&server, "/v1"), "k".into(), "m".into(), 8);
    let texts: Vec<String> = (0..100).map(|i| format!("text number {i}")).collect();
    assert_eq!(e.embed(&texts).await.unwrap().len(), 100);
}

#[tokio::test]
async fn openai_embeddings_reject_wrong_dimension() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"data": [{"index": 0, "embedding": [0.1, 0.2]}]})),
        )
        .mount(&server)
        .await;
    let e = OpenAiEmbedder::new(http(&server, "/v1"), "k".into(), "m".into(), 8);
    let err = e.embed(&["x".to_string()]).await.unwrap_err();
    assert!(matches!(err, ModelError::Decode(_)), "{err}");
    assert!(!err.is_retryable());
}

#[tokio::test]
async fn openai_chat_request_shape() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(header("authorization", "Bearer sk-test"))
        .and(body_partial_json(json!({
            "model": "gpt-4o-mini", "temperature": 0, "max_tokens": 200,
            "messages": [{"role": "system", "content": "Answer only from the sources."}]
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"index": 0, "message": {"role": "assistant", "content": "They are kept for 35 days [1]."}}]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let g = OpenAiChat::new(http(&server, "/v1"), "sk-test".into(), "gpt-4o-mini".into());
    assert_eq!(g.name(), "openai:gpt-4o-mini");
    assert_eq!(g.generate(&gen_request()).await.unwrap(), "They are kept for 35 days [1].");
}

#[tokio::test]
async fn provider_errors_are_classified() {
    let server = MockServer::start().await;
    Mock::given(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(429).set_body_json(json!({"error": {"message": "slow down"}})))
        .mount(&server)
        .await;
    Mock::given(path("/bad/chat/completions"))
        .respond_with(ResponseTemplate::new(400).set_body_json(json!({"error": {"message": "bad model"}})))
        .mount(&server)
        .await;
    let g = OpenAiChat::new(http(&server, "/v1"), "k".into(), "m".into());
    match g.generate(&gen_request()).await.unwrap_err() {
        e @ ModelError::Status { status: 429, .. } => {
            assert!(e.is_retryable());
            assert!(e.to_string().contains("slow down"));
        }
        other => panic!("{other}"),
    }
    let g = OpenAiChat::new(http(&server, "/bad"), "k".into(), "m".into());
    let e = g.generate(&gen_request()).await.unwrap_err();
    assert!(matches!(e, ModelError::Status { status: 400, .. }) && !e.is_retryable());
    // Nothing listens on port 9 (discard); the connection fails.
    let g =
        OpenAiChat::new(ModelHttp::new("http://127.0.0.1:9", Duration::from_secs(2)).unwrap(), "k".into(), "m".into());
    let e = g.generate(&gen_request()).await.unwrap_err();
    assert!(matches!(e, ModelError::Transport(_)) && e.is_retryable());
}

/// Rejects requests that carry sampling parameters, which API version 2026-10-21 refuses.
struct NoSampling;

impl wiremock::Match for NoSampling {
    fn matches(&self, req: &Request) -> bool {
        let body: Value = serde_json::from_slice(&req.body).unwrap_or_default();
        ["temperature", "top_p", "top_k"].iter().all(|k| body.get(k).is_none())
    }
}

#[tokio::test]
async fn anthropic_messages_request_shape() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/messages"))
        .and(header("x-api-key", "sk-ant-test"))
        .and(header("anthropic-version", ANTHROPIC_VERSION))
        .and(body_partial_json(
            json!({"model": "claude-sonnet-5-5", "max_tokens": 200 + ANTHROPIC_THINKING_TOKENS, "system": "Answer only from the sources."}),
        ))
        .and(NoSampling)
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "type": "message", "role": "assistant", "stop_reason": "end_turn",
            "content": [{"type": "text", "text": "Snapshots are kept "}, {"type": "text", "text": "for 35 days [1]."}]
        })))
        .expect(1)
        .mount(&server)
        .await;
    let g = AnthropicMessages::new(http(&server, ""), "sk-ant-test".into(), "claude-sonnet-5-5".into());
    assert_eq!(g.name(), "anthropic:claude-sonnet-5-5");
    assert_eq!(g.generate(&gen_request()).await.unwrap(), "Snapshots are kept for 35 days [1].");
}

#[tokio::test]
async fn anthropic_refusal_and_empty_content() {
    let server = MockServer::start().await;
    Mock::given(path("/a/v1/messages"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({"stop_reason": "refusal", "content": []})))
        .mount(&server)
        .await;
    Mock::given(path("/b/v1/messages"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({"stop_reason": "max_tokens", "content": [{"type": "thinking", "thinking": ""}]})),
        )
        .mount(&server)
        .await;
    let g = AnthropicMessages::new(http(&server, "/a"), "k".into(), "m".into());
    assert_eq!(g.generate(&gen_request()).await.unwrap(), REFUSAL);
    let g = AnthropicMessages::new(http(&server, "/b"), "k".into(), "m".into());
    match g.generate(&gen_request()).await {
        Err(ModelError::Decode(m)) => assert!(m.contains("max_tokens"), "{m}"),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn engine_end_to_end_with_mocked_providers() {
    let server = MockServer::start().await;
    Mock::given(path("/v1/embeddings")).respond_with(EmbeddingResponder(HashingEmbedder::new(32))).mount(&server).await;
    Mock::given(path("/v1/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "choices": [{"message": {"content": "Automatic snapshots are kept for 35 days [1]. They are free forever [4]."}}]
        })))
        .mount(&server)
        .await;
    let embedder = Arc::new(OpenAiEmbedder::new(http(&server, "/v1"), "k".into(), "text-embedding-3-small".into(), 32));
    let generator = Arc::new(OpenAiChat::new(http(&server, "/v1"), "k".into(), "gpt-4o-mini".into()));
    let engine = Engine::new(
        Arc::new(MemoryStore::new()),
        embedder,
        generator,
        Arc::new(NoopEvents),
        None,
        Metrics::new(),
        EngineSettings::default(),
    );
    engine.create_collection(CreateCollection { name: "kb".into(), ..Default::default() }).await.unwrap();
    let docs = vse::corpus::documents()
        .into_iter()
        .filter(|d| d.id.starts_with("volume") || d.id.starts_with("block"))
        .collect::<Vec<TextDocument>>();
    engine.upsert_documents("kb", docs).await.unwrap();
    let r = engine
        .ask(
            "kb",
            AskRequest { question: "How long are automatic snapshots kept?".into(), k: Some(3), ..Default::default() },
        )
        .await
        .unwrap();
    assert!(!r.refused, "{r:?}");
    assert_eq!(r.generator, "openai:gpt-4o-mini");
    // [4] is not among the 3 retrieved passages, so that sentence is dropped.
    assert_eq!(r.answer, "Automatic snapshots are kept for 35 days [1].");
    assert_eq!(r.dropped_sentences, 1);
    assert_eq!(r.citations[0].id, "volume-snapshots");
}
