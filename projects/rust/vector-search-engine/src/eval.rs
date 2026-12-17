// Author: Animesh Kumar Dubey

//! `vse eval`: retrieval quality (recall@k and MRR at document level) of the HNSW
//! index, of exact search over the same vectors, and of pgvector exact search when
//! Postgres is the store; and answer quality (answered, expected text found, citation
//! validity, refusals of unanswerable questions) over labelled questions.

use std::time::Instant;

use serde::Serialize;

use crate::corpus::EvalQuestion;
use crate::engine::{AskRequest, Engine, EngineError, SearchQuery};

/// Retrieval scores of one method.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct RetrievalScores {
    /// Method name.
    pub method: String,
    /// Mean recall@k over answerable questions.
    pub recall_at_k: f64,
    /// Mean reciprocal rank of the first relevant document.
    pub mrr: f64,
    /// Share of questions whose first result is relevant.
    pub hit_at_1: f64,
    /// Median latency per query, microseconds (search only, not embedding).
    pub p50_us: f64,
}

/// Answer scores.
#[derive(Debug, Clone, Default, Serialize, PartialEq)]
pub struct AnswerScores {
    /// Answerable questions.
    pub answerable: usize,
    /// Of those, answered (not refused).
    pub answered: usize,
    /// Of the answered, the answer contains the expected text.
    pub expected_text_found: usize,
    /// Of the answered, at least one citation points to a relevant document.
    pub cited_relevant: usize,
    /// Sentences kept by the citation check / sentences generated (answered questions).
    pub citation_validity: f64,
    /// Unanswerable questions.
    pub unanswerable: usize,
    /// Of those, correctly refused.
    pub refused_unanswerable: usize,
}

/// One question's outcome, for the JSON report.
#[derive(Debug, Clone, Serialize)]
pub struct QuestionResult {
    /// Question id.
    pub id: String,
    /// Documents retrieved by HNSW, in order.
    pub hnsw_docs: Vec<String>,
    /// Whether the answer was refused.
    pub refused: bool,
    /// The answer.
    pub answer: String,
    /// Support score.
    pub support: f64,
}

/// Full report.
#[derive(Debug, Clone, Serialize)]
pub struct EvalReport {
    /// Collection evaluated.
    pub collection: String,
    /// Results per question retrieved (k).
    pub k: usize,
    /// Embedder.
    pub embedder: String,
    /// Generator.
    pub generator: String,
    /// Retrieval per method.
    pub retrieval: Vec<RetrievalScores>,
    /// Answers.
    pub answers: AnswerScores,
    /// Per question.
    pub questions: Vec<QuestionResult>,
}

/// Distinct documents in rank order.
fn dedupe(ids: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    for id in ids {
        if !out.contains(&id) {
            out.push(id);
        }
    }
    out
}

/// recall@k and reciprocal rank of one ranked list of documents.
pub fn score(ranked: &[String], relevant: &[String], k: usize) -> (f64, f64) {
    if relevant.is_empty() {
        return (0.0, 0.0);
    }
    let top = &ranked[..ranked.len().min(k)];
    let recall = relevant.iter().filter(|r| top.contains(r)).count() as f64 / relevant.len() as f64;
    let rr = top.iter().position(|d| relevant.contains(d)).map(|p| 1.0 / (p + 1) as f64).unwrap_or(0.0);
    (recall, rr)
}

#[derive(Default)]
struct Acc {
    recall: f64,
    rr: f64,
    hit1: f64,
    lat: Vec<f64>,
}

impl Acc {
    fn add(&mut self, ranked: &[String], relevant: &[String], k: usize, micros: f64) {
        let (r, rr) = score(ranked, relevant, k);
        self.recall += r;
        self.rr += rr;
        self.hit1 += if rr == 1.0 { 1.0 } else { 0.0 };
        self.lat.push(micros);
    }

    fn finish(mut self, method: &str, n: usize) -> RetrievalScores {
        self.lat.sort_by(f64::total_cmp);
        let n = n.max(1) as f64;
        RetrievalScores {
            method: method.into(),
            recall_at_k: self.recall / n,
            mrr: self.rr / n,
            hit_at_1: self.hit1 / n,
            p50_us: self.lat.get(self.lat.len() / 2).copied().unwrap_or(0.0),
        }
    }
}

/// Runs the evaluation. Retrieval asks for `k * 4` chunks and scores the first `k`
/// distinct documents.
pub async fn run(
    engine: &Engine,
    collection: &str,
    questions: &[EvalQuestion],
    k: usize,
) -> Result<EvalReport, EngineError> {
    let mut hnsw = Acc::default();
    let mut exact = Acc::default();
    let mut pg = Acc::default();
    let mut pg_available = false;
    let mut answers = AnswerScores::default();
    let mut kept_sentences = 0usize;
    let mut total_sentences = 0usize;
    let mut results = Vec::new();
    let chunk_k = (k * 4).min(engine.settings().max_k);
    for q in questions {
        let v = engine.embed_text(&q.question).await?;
        let t = Instant::now();
        let search = engine
            .search(
                collection,
                SearchQuery {
                    vector: Some(v.clone()),
                    k: Some(chunk_k),
                    include_text: Some(false),
                    ..Default::default()
                },
            )
            .await?;
        let hnsw_us = t.elapsed().as_secs_f64() * 1e6;
        let hnsw_docs = dedupe(search.hits.into_iter().map(|h| h.id));
        let t = Instant::now();
        let exact_docs = dedupe(engine.exact_search(collection, &v, chunk_k)?.into_iter().map(|(d, _, _)| d));
        let exact_us = t.elapsed().as_secs_f64() * 1e6;
        let t = Instant::now();
        let pg_docs = engine.store_exact_search(collection, &v, chunk_k).await?;
        let pg_us = t.elapsed().as_secs_f64() * 1e6;

        let ask = engine.ask(collection, AskRequest { question: q.question.clone(), ..Default::default() }).await?;
        if q.answerable {
            hnsw.add(&hnsw_docs, &q.relevant, k, hnsw_us);
            exact.add(&exact_docs, &q.relevant, k, exact_us);
            if let Some(hits) = pg_docs {
                pg_available = true;
                pg.add(&dedupe(hits.into_iter().map(|h| h.doc_id)), &q.relevant, k, pg_us);
            }
            answers.answerable += 1;
            if !ask.refused {
                answers.answered += 1;
                if q.expected.as_deref().is_some_and(|e| ask.answer.contains(e)) {
                    answers.expected_text_found += 1;
                }
                if ask.citations.iter().any(|c| q.relevant.contains(&c.id)) {
                    answers.cited_relevant += 1;
                }
                kept_sentences += ask.sentences.iter().filter(|s| s.valid).count();
                total_sentences += ask.sentences.len();
            }
        } else {
            answers.unanswerable += 1;
            if ask.refused {
                answers.refused_unanswerable += 1;
            }
        }
        results.push(QuestionResult {
            id: q.id.clone(),
            hnsw_docs: hnsw_docs.into_iter().take(k).collect(),
            refused: ask.refused,
            answer: ask.answer,
            support: ask.support,
        });
    }
    answers.citation_validity = if total_sentences == 0 { 0.0 } else { kept_sentences as f64 / total_sentences as f64 };
    let n = answers.answerable;
    let mut retrieval = vec![hnsw.finish("hnsw (in-memory)", n), exact.finish("exact (in-memory brute force)", n)];
    if pg_available {
        retrieval.push(pg.finish("pgvector exact (sequential scan)", n));
    }
    Ok(EvalReport {
        collection: collection.into(),
        k,
        embedder: engine.embedder().name().into(),
        generator: engine.generator().name().into(),
        retrieval,
        answers,
        questions: results,
    })
}

/// Renders the report as Markdown tables.
pub fn table(r: &EvalReport) -> String {
    let mut s = format!(
        "collection={} k={} embedder={} generator={}\n\n| method | recall@{} | MRR | hit@1 | p50 search (us) |\n|---|---:|---:|---:|---:|\n",
        r.collection, r.k, r.embedder, r.generator, r.k
    );
    for m in &r.retrieval {
        s.push_str(&format!(
            "| {} | {:.3} | {:.3} | {:.3} | {:.0} |\n",
            m.method, m.recall_at_k, m.mrr, m.hit_at_1, m.p50_us
        ));
    }
    let a = &r.answers;
    s.push_str(&format!(
        "\n| answers | value |\n|---|---:|\n\
         | answerable questions answered | {}/{} |\n\
         | answers containing the expected text | {}/{} |\n\
         | answers citing a relevant document | {}/{} |\n\
         | citation validity (sentences kept / generated) | {:.3} |\n\
         | unanswerable questions refused | {}/{} |\n",
        a.answered,
        a.answerable,
        a.expected_text_found,
        a.answered,
        a.cited_relevant,
        a.answered,
        a.citation_validity,
        a.refused_unanswerable,
        a.unanswerable
    ));
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scores_are_document_level() {
        let ranked: Vec<String> = ["b", "a", "c"].iter().map(|s| s.to_string()).collect();
        assert_eq!(score(&ranked, &["a".to_string()], 3), (1.0, 0.5));
        assert_eq!(score(&ranked, &["a".to_string()], 1), (0.0, 0.0));
        assert_eq!(score(&ranked, &["z".to_string()], 3), (0.0, 0.0));
        assert_eq!(dedupe(["a", "a", "b"].iter().map(|s| s.to_string())), vec!["a", "b"]);
    }
}
