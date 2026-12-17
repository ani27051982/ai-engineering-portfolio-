// Author: Animesh Kumar Dubey

//! The bundled synthetic corpus: 31 Markdown documents about Larkspur Cloud, a
//! fictional cloud platform, and labelled evaluation questions. Everything in it is
//! invented. The files live in `data/` and are compiled into the binary so `vse ingest`,
//! `vse ask` and `vse eval` work without a checkout.

use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::engine::TextDocument;

/// `(id, markdown)` of every bundled document.
pub const DOCUMENTS: &[(&str, &str)] = &[
    ("alerting", include_str!("../data/corpus/alerting.md")),
    ("api-keys", include_str!("../data/corpus/api-keys.md")),
    ("audit-logs", include_str!("../data/corpus/audit-logs.md")),
    ("autoscaling-groups", include_str!("../data/corpus/autoscaling-groups.md")),
    ("billing", include_str!("../data/corpus/billing.md")),
    ("block-volumes", include_str!("../data/corpus/block-volumes.md")),
    ("cache-service", include_str!("../data/corpus/cache-service.md")),
    ("certificates", include_str!("../data/corpus/certificates.md")),
    ("compute-instances", include_str!("../data/corpus/compute-instances.md")),
    ("container-registry", include_str!("../data/corpus/container-registry.md")),
    ("database-backups", include_str!("../data/corpus/database-backups.md")),
    ("dns", include_str!("../data/corpus/dns.md")),
    ("event-streams", include_str!("../data/corpus/event-streams.md")),
    ("identity-and-access", include_str!("../data/corpus/identity-and-access.md")),
    ("instance-types", include_str!("../data/corpus/instance-types.md")),
    ("kubernetes-service", include_str!("../data/corpus/kubernetes-service.md")),
    ("load-balancers", include_str!("../data/corpus/load-balancers.md")),
    ("managed-postgres", include_str!("../data/corpus/managed-postgres.md")),
    ("message-queues", include_str!("../data/corpus/message-queues.md")),
    ("monitoring-metrics", include_str!("../data/corpus/monitoring-metrics.md")),
    ("object-lifecycle", include_str!("../data/corpus/object-lifecycle.md")),
    ("object-storage", include_str!("../data/corpus/object-storage.md")),
    ("overview", include_str!("../data/corpus/overview.md")),
    ("quotas-and-limits", include_str!("../data/corpus/quotas-and-limits.md")),
    ("regions-and-zones", include_str!("../data/corpus/regions-and-zones.md")),
    ("secrets-vault", include_str!("../data/corpus/secrets-vault.md")),
    ("serverless-functions", include_str!("../data/corpus/serverless-functions.md")),
    ("status-and-incidents", include_str!("../data/corpus/status-and-incidents.md")),
    ("support-and-sla", include_str!("../data/corpus/support-and-sla.md")),
    ("virtual-networks", include_str!("../data/corpus/virtual-networks.md")),
    ("volume-snapshots", include_str!("../data/corpus/volume-snapshots.md")),
];

/// Labelled questions, one JSON object per line.
pub const QUESTIONS: &str = include_str!("../data/eval/questions.jsonl");

/// One labelled evaluation question.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EvalQuestion {
    /// Id.
    pub id: String,
    /// The question.
    pub question: String,
    /// Ids of the documents that answer it (empty when unanswerable).
    #[serde(default)]
    pub relevant: Vec<String>,
    /// Whether the corpus answers it.
    pub answerable: bool,
    /// Text a correct answer contains.
    #[serde(default)]
    pub expected: Option<String>,
}

/// The bundled documents, with `source` and `topic` metadata.
pub fn documents() -> Vec<TextDocument> {
    DOCUMENTS
        .iter()
        .map(|(id, text)| TextDocument {
            id: (*id).to_string(),
            text: (*text).to_string(),
            title: None,
            metadata: json!({"source": "larkspur-corpus", "topic": id}).as_object().cloned().unwrap_or_default(),
        })
        .collect()
}

/// Reads every `*.md` file of a directory as a document (id = file stem).
pub fn documents_from_dir(dir: &Path) -> std::io::Result<Vec<TextDocument>> {
    let mut out = Vec::new();
    let mut entries: Vec<_> = std::fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.path());
    for e in entries {
        let path = e.path();
        if path.extension().and_then(|x| x.to_str()) != Some("md") {
            continue;
        }
        let id = path.file_stem().and_then(|s| s.to_str()).unwrap_or_default().to_string();
        let text = std::fs::read_to_string(&path)?;
        let metadata =
            json!({"source": dir.display().to_string(), "topic": id}).as_object().cloned().unwrap_or_default();
        out.push(TextDocument { id, text, title: None, metadata });
    }
    Ok(out)
}

/// Parses JSON lines of questions.
pub fn parse_questions(jsonl: &str) -> Result<Vec<EvalQuestion>, serde_json::Error> {
    jsonl.lines().filter(|l| !l.trim().is_empty()).map(serde_json::from_str).collect()
}

/// The bundled questions.
pub fn questions() -> Vec<EvalQuestion> {
    parse_questions(QUESTIONS).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn corpus_and_questions_are_consistent() {
        let ids: HashSet<&str> = DOCUMENTS.iter().map(|(id, _)| *id).collect();
        assert_eq!(ids.len(), DOCUMENTS.len());
        assert!(DOCUMENTS.len() >= 30);
        let qs = parse_questions(QUESTIONS).unwrap();
        assert!(qs.len() >= 40);
        for q in &qs {
            assert_eq!(q.answerable, !q.relevant.is_empty(), "{}", q.id);
            for r in &q.relevant {
                assert!(ids.contains(r.as_str()), "{} -> {r}", q.id);
                let text = DOCUMENTS.iter().find(|(id, _)| id == r).map(|(_, t)| *t).unwrap();
                if let Some(e) = &q.expected {
                    assert!(text.contains(e.as_str()), "{}: {e:?} not in {r}", q.id);
                }
            }
        }
    }

    #[test]
    fn every_document_has_a_title_and_sections() {
        for d in documents() {
            assert!(crate::text::markdown_title(&d.text).is_some(), "{}", d.id);
            assert!(!crate::text::chunk_text(&d.text, Default::default()).is_empty());
        }
    }
}
