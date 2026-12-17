// Author: Animesh Kumar Dubey

//! LLM guardrail proxy: OpenAI- and Anthropic-compatible endpoints with PII redaction,
//! prompt-injection scoring, streamed output scanning, budgets, rate limits and an
//! audit trail of every decision.

pub mod admin;
pub mod app;
pub mod bench;
pub mod config;
pub mod decisions;
pub mod detect;
pub mod eval;
pub mod guard;
pub mod limits;
pub mod metrics;
pub mod policy;
pub mod protocol;
pub mod proxy;
pub mod redact;
pub mod store;
pub mod stream;
pub mod synth;
pub mod tokens;
pub mod train;
pub mod upstream;
