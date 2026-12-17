// Author: Animesh Kumar Dubey

//! Vector search engine with its own HNSW index and retrieval augmented answering.
//!
//! The crate is organised in layers:
//!
//! * [`index`]: the HNSW graph, the exact baseline, filters and snapshots. No I/O.
//! * [`text`], [`embed`], [`llm`], [`rag`]: chunking, embedders, answer generators and
//!   the grounded answering pipeline with citation checks.
//! * [`engine`]: collections, documents and chunks; keeps the in-memory index in step
//!   with the [`store`] (Postgres or memory), the [`cache`] (Redis) and the [`events`]
//!   (Kafka).
//! * [`api`], [`cli`]: the HTTP service and the `vse` command line.
#![warn(missing_docs)]

pub mod api;
pub mod app;
pub mod bench;
pub mod cache;
pub mod config;
pub mod corpus;
pub mod embed;
pub mod engine;
pub mod eval;
pub mod events;
pub mod index;
pub mod llm;
pub mod metrics;
pub mod models;
pub mod rag;
pub mod store;
pub mod text;
