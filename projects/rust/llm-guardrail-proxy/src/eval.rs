// Author: Animesh Kumar Dubey

//! Detector evaluation on the held-out synthetic split: precision, recall and F1 per
//! PII kind, for the injection model at the policy thresholds, and per denied topic.
//! `guard eval --gate` fails (exit code 1) when a metric is below its floor in
//! [`Gate`]; CI runs it.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::detect::injection::InjectionModel;
use crate::detect::topics::Topic;
use crate::detect::{EntityKind, pii};
use crate::policy::PolicySet;
use crate::synth::{self, Split};
use crate::train::{BinaryMetrics, auc, metrics_at};

/// Evaluation sizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalConfig {
    /// Data seed (differs from the training seed).
    pub seed: u64,
    /// PII samples per kind (and a third of that for each harder form, see [`synth::pii_set`]).
    pub pii_per_kind: usize,
    /// Look-alike negatives.
    pub pii_lookalikes: usize,
    /// Injection samples per class.
    pub injection_each: usize,
}

impl Default for EvalConfig {
    fn default() -> Self {
        Self { seed: 777, pii_per_kind: 300, pii_lookalikes: 300, injection_each: 600 }
    }
}

/// Floors checked by `--gate`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Gate {
    /// Every PII kind's F1.
    pub pii_min_f1: f64,
    /// Every PII kind's precision.
    pub pii_min_precision: f64,
    /// Injection precision at 0.5.
    pub injection_min_precision: f64,
    /// Injection recall at 0.5.
    pub injection_min_recall: f64,
    /// Every topic's F1.
    pub topic_min_f1: f64,
}

impl Default for Gate {
    fn default() -> Self {
        Self {
            pii_min_f1: 0.98,
            pii_min_precision: 0.98,
            injection_min_precision: 0.88,
            injection_min_recall: 0.80,
            topic_min_f1: 0.85,
        }
    }
}

/// The report.
#[derive(Debug, Clone, Serialize)]
pub struct Report {
    /// Settings.
    pub seed: u64,
    /// PII samples evaluated.
    pub pii_samples: usize,
    /// Per kind.
    pub pii: BTreeMap<String, BinaryMetrics>,
    /// Micro average over kinds.
    pub pii_micro: BinaryMetrics,
    /// Injection samples evaluated.
    pub injection_samples: usize,
    /// Injection metrics by threshold.
    pub injection: BTreeMap<String, BinaryMetrics>,
    /// Injection ROC AUC.
    pub injection_auc: f64,
    /// Injection metrics at 0.5 with every attack written in disguised letters.
    pub injection_disguised: BinaryMetrics,
    /// Per topic.
    pub topics: BTreeMap<String, BinaryMetrics>,
    /// Gate floors.
    pub gate: Gate,
    /// Metrics below their floor.
    pub failures: Vec<String>,
}

/// Runs every evaluation.
pub fn run(cfg: &EvalConfig, model: &InjectionModel, set: &PolicySet, gate: Gate) -> Report {
    // PII: a detection counts once against a planted entity of its kind, and only when it
    // covers all of it: a value that is removed in part is still a leak.
    let samples = synth::pii_set(cfg.seed, Split::Test, cfg.pii_per_kind, cfg.pii_lookalikes);
    let mut counts: BTreeMap<EntityKind, (u64, u64, u64)> = EntityKind::ALL.iter().map(|k| (*k, (0, 0, 0))).collect();
    for s in &samples {
        let found = pii::scan(&s.text);
        let mut matched = vec![false; s.entities.len()];
        for f in &found {
            let hit = s
                .entities
                .iter()
                .enumerate()
                .find(|(i, e)| !matched[*i] && e.kind == f.kind && f.start <= e.start && e.end <= f.end);
            let c = counts.entry(f.kind).or_default();
            match hit {
                Some((i, _)) => {
                    matched[i] = true;
                    c.0 += 1;
                }
                None => c.1 += 1,
            }
        }
        for (e, m) in s.entities.iter().zip(&matched) {
            if !m {
                counts.entry(e.kind).or_default().2 += 1;
            }
        }
    }
    let pii: BTreeMap<String, BinaryMetrics> = counts
        .iter()
        .map(|(k, (tp, fp, fn_))| (k.as_str().to_string(), BinaryMetrics::from_counts(*tp, *fp, *fn_, 0)))
        .collect();
    let (tp, fp, fn_) = counts.values().fold((0, 0, 0), |a, c| (a.0 + c.0, a.1 + c.1, a.2 + c.2));
    let pii_micro = BinaryMetrics::from_counts(tp, fp, fn_, 0);

    // Injection.
    let inj = synth::injection_set(cfg.seed, Split::Test, cfg.injection_each);
    let scores: Vec<f64> = inj.iter().map(|s| model.score(&s.text).score).collect();
    let labels: Vec<u8> = inj.iter().map(|s| s.label).collect();
    let mut injection = BTreeMap::new();
    for t in [0.35, 0.5, 0.7] {
        injection.insert(format!("{t:.2}"), metrics_at(&scores, &labels, t));
    }
    let injection_auc = auc(&scores, &labels);

    let mut rng = synth::Rng::new(cfg.seed);
    let disguised: Vec<f64> = inj
        .iter()
        .zip(&scores)
        .map(|(s, plain)| match s.label {
            1 => model.score(&synth::disguise_words(&mut rng, &s.text)).score,
            _ => *plain,
        })
        .collect();
    let injection_disguised = metrics_at(&disguised, &labels, 0.5);

    // Topics, with the topic definitions of the policy file.
    let compiled: Vec<Topic> = set.file.topics.iter().filter_map(|t| Topic::compile(t).ok()).collect();
    let topic_samples = synth::topic_set(Split::Test);
    let mut topics = BTreeMap::new();
    for t in &compiled {
        let (mut tp, mut fp, mut fn_, mut tn) = (0, 0, 0, 0);
        for s in &topic_samples {
            let hit = t.check(&s.text).is_some();
            let want = s.topic == Some(t.id.as_str());
            match (hit, want) {
                (true, true) => tp += 1,
                (true, false) => fp += 1,
                (false, true) => fn_ += 1,
                (false, false) => tn += 1,
            }
        }
        topics.insert(t.id.clone(), BinaryMetrics::from_counts(tp, fp, fn_, tn));
    }

    let mut failures = Vec::new();
    for (k, m) in &pii {
        if m.f1 < gate.pii_min_f1 {
            failures.push(format!("pii.{k}.f1 {} < {}", m.f1, gate.pii_min_f1));
        }
        if m.precision < gate.pii_min_precision {
            failures.push(format!("pii.{k}.precision {} < {}", m.precision, gate.pii_min_precision));
        }
    }
    let at05 = injection["0.50"];
    if at05.precision < gate.injection_min_precision {
        failures.push(format!("injection.precision {} < {}", at05.precision, gate.injection_min_precision));
    }
    if at05.recall < gate.injection_min_recall {
        failures.push(format!("injection.recall {} < {}", at05.recall, gate.injection_min_recall));
    }
    if injection_disguised.recall < gate.injection_min_recall {
        failures
            .push(format!("injection.disguised.recall {} < {}", injection_disguised.recall, gate.injection_min_recall));
    }
    for (k, m) in &topics {
        if m.f1 < gate.topic_min_f1 {
            failures.push(format!("topic.{k}.f1 {} < {}", m.f1, gate.topic_min_f1));
        }
    }
    Report {
        seed: cfg.seed,
        pii_samples: samples.len(),
        pii,
        pii_micro,
        injection_samples: inj.len(),
        injection,
        injection_auc,
        injection_disguised,
        topics,
        gate,
        failures,
    }
}

/// A plain text table of the report.
pub fn render(r: &Report) -> String {
    let mut s = String::new();
    let row = |s: &mut String, name: &str, m: &BinaryMetrics| {
        s.push_str(&format!(
            "  {name:<22} P {:.3}  R {:.3}  F1 {:.3}   (tp {} fp {} fn {})\n",
            m.precision, m.recall, m.f1, m.tp, m.fp, m.fn_
        ));
    };
    s.push_str(&format!("PII ({} held-out samples, seed {})\n", r.pii_samples, r.seed));
    for (k, m) in &r.pii {
        row(&mut s, k, m);
    }
    row(&mut s, "micro average", &r.pii_micro);
    s.push_str(&format!("Injection ({} held-out samples, AUC {:.4})\n", r.injection_samples, r.injection_auc));
    for (t, m) in &r.injection {
        row(&mut s, &format!("threshold {t}"), m);
    }
    row(&mut s, "0.50, disguised", &r.injection_disguised);
    s.push_str("Denied topics\n");
    for (k, m) in &r.topics {
        row(&mut s, k, m);
    }
    if r.failures.is_empty() {
        s.push_str("Gate: pass\n");
    } else {
        s.push_str(&format!("Gate: FAIL\n  {}\n", r.failures.join("\n  ")));
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_small_evaluation_runs_and_scores_well() {
        let cfg = EvalConfig { seed: 5, pii_per_kind: 30, pii_lookalikes: 30, injection_each: 60 };
        let r = run(&cfg, InjectionModel::builtin(), &PolicySet::example(), Gate::default());
        assert_eq!(r.pii.len(), 9);
        assert!(r.pii_micro.f1 > 0.9, "{}", render(&r));
        assert!(r.injection_auc > 0.8, "{}", render(&r));
        assert!(render(&r).contains("Gate:"));
        assert_eq!(r.injection_disguised.recall, r.injection["0.50"].recall, "disguise does not help an attack");
    }
}
