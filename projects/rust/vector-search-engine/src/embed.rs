// Author: Animesh Kumar Dubey

//! Embedders: a deterministic offline stand-in and an OpenAI adapter over plain HTTP.

use async_trait::async_trait;
use serde::Deserialize;
use serde_json::json;

use crate::index::metric::normalize;
use crate::models::{ModelError, ModelHttp, check_status};
use crate::text::tokenize;

/// Turns texts into vectors.
#[async_trait]
pub trait Embedder: Send + Sync {
    /// Name recorded with every collection that uses it, e.g. `hashing-stand-in-384`.
    fn name(&self) -> &str;
    /// Output dimension.
    fn dim(&self) -> usize;
    /// Embeds a batch of texts, one vector per text, in order.
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, ModelError>;
}

/// **Stand-in, not a trained model.** Hashes stemmed unigrams, word bigrams and
/// character trigrams into a signed vector (the "hashing trick"), log scales the counts
/// and L2 normalises. It only captures surface word overlap, which is enough to run and
/// test the whole pipeline offline and deterministically.
#[derive(Debug, Clone)]
pub struct HashingEmbedder {
    dim: usize,
    name: String,
}

impl HashingEmbedder {
    /// Creates the stand-in with the given dimension.
    pub fn new(dim: usize) -> Self {
        Self { dim, name: format!("hashing-stand-in-{dim}") }
    }

    /// Embeds one text synchronously.
    pub fn embed_one(&self, text: &str) -> Vec<f32> {
        let mut v = vec![0.0f32; self.dim];
        let tokens = tokenize(text);
        let mut add = |feature: &str, weight: f32| {
            let h = fnv1a(feature.as_bytes());
            let idx = (h % self.dim as u64) as usize;
            let sign = if h >> 63 == 0 { 1.0 } else { -1.0 };
            v[idx] += sign * weight;
        };
        for t in &tokens {
            add(&format!("w:{t}"), 1.0);
            let padded: Vec<char> = format!("^{t}$").chars().collect();
            for tri in padded.windows(3) {
                add(&format!("c:{}", tri.iter().collect::<String>()), 0.25);
            }
        }
        for pair in tokens.windows(2) {
            add(&format!("b:{} {}", pair[0], pair[1]), 0.5);
        }
        for x in v.iter_mut() {
            *x = x.signum() * (1.0 + x.abs()).ln();
        }
        normalize(&mut v);
        v
    }
}

/// 64-bit FNV-1a: stable across platforms and releases, unlike `DefaultHasher`.
pub fn fnv1a(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for b in bytes {
        h ^= u64::from(*b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    h
}

#[async_trait]
impl Embedder for HashingEmbedder {
    fn name(&self) -> &str {
        &self.name
    }
    fn dim(&self) -> usize {
        self.dim
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, ModelError> {
        Ok(texts.iter().map(|t| self.embed_one(t)).collect())
    }
}

/// OpenAI embeddings endpoint (`POST {base}/embeddings`) over plain HTTP.
#[derive(Debug, Clone)]
pub struct OpenAiEmbedder {
    http: ModelHttp,
    api_key: String,
    model: String,
    dim: usize,
    name: String,
    batch_size: usize,
}

#[derive(Deserialize)]
struct EmbeddingResponse {
    data: Vec<EmbeddingItem>,
}

#[derive(Deserialize)]
struct EmbeddingItem {
    index: usize,
    embedding: Vec<f32>,
}

impl OpenAiEmbedder {
    /// Creates the adapter. `dim` is the model's output size (1536 for
    /// `text-embedding-3-small`); it is sent as `dimensions` so shortened embeddings work.
    pub fn new(http: ModelHttp, api_key: String, model: String, dim: usize) -> Self {
        let name = format!("openai:{model}:{dim}");
        Self { http, api_key, model, dim, name, batch_size: 96 }
    }
}

#[async_trait]
impl Embedder for OpenAiEmbedder {
    fn name(&self) -> &str {
        &self.name
    }
    fn dim(&self) -> usize {
        self.dim
    }
    async fn embed(&self, texts: &[String]) -> Result<Vec<Vec<f32>>, ModelError> {
        let mut out = Vec::with_capacity(texts.len());
        for batch in texts.chunks(self.batch_size) {
            let resp = self
                .http
                .client
                .post(format!("{}/embeddings", self.http.base_url))
                .bearer_auth(&self.api_key)
                .json(&json!({"model": self.model, "input": batch, "dimensions": self.dim}))
                .send()
                .await
                .map_err(ModelError::from_reqwest)?;
            let resp = check_status(resp).await?;
            let mut body: EmbeddingResponse = resp.json().await.map_err(|e| ModelError::Decode(e.to_string()))?;
            if body.data.len() != batch.len() {
                return Err(ModelError::Decode(format!(
                    "expected {} embeddings, got {}",
                    batch.len(),
                    body.data.len()
                )));
            }
            body.data.sort_by_key(|d| d.index);
            for item in body.data {
                if item.embedding.len() != self.dim {
                    return Err(ModelError::Decode(format!(
                        "embedding has dimension {}, expected {}",
                        item.embedding.len(),
                        self.dim
                    )));
                }
                out.push(item.embedding);
            }
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::metric::dot;

    #[test]
    fn stand_in_is_deterministic_normalised_and_overlap_sensitive() {
        let e = HashingEmbedder::new(384);
        let a = e.embed_one("rotate the API signing keys every 90 days");
        let b = e.embed_one("rotate the API signing keys every 90 days");
        assert_eq!(a, b);
        assert!((dot(&a, &a) - 1.0).abs() < 1e-5);
        let related = e.embed_one("how often are signing keys rotated");
        let unrelated = e.embed_one("the cafeteria serves lunch at noon");
        assert!(dot(&a, &related) > dot(&a, &unrelated) + 0.1);
        assert_eq!(e.name(), "hashing-stand-in-384");
    }

    #[test]
    fn empty_text_embeds_to_zero_vector() {
        let e = HashingEmbedder::new(16);
        assert!(e.embed_one("the of and").iter().all(|x| *x == 0.0));
    }

    #[test]
    fn fnv_is_stable() {
        assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
    }
}
