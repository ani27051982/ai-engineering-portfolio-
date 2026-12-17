// Author: Animesh Kumar Dubey

//! Offline training of the injection model: logistic regression by full-batch
//! gradient descent with L2 regularisation, on the features of
//! [`crate::detect::injection::features`] over the synthetic training split. The
//! result, with its held-out metrics, is written to `model/injection_lr.json`.

use serde_json::json;
use sha2::{Digest, Sha256};

use crate::detect::injection::{FEATURES, InjectionModel, N_FEATURES, features, sigmoid};
use crate::synth::{self, LabelledText, Split};

/// Training settings.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TrainConfig {
    /// Data seed.
    pub seed: u64,
    /// Benign and attack samples each, per split.
    pub n_each: usize,
    /// Gradient steps.
    pub epochs: usize,
    /// Step size.
    pub learning_rate: f64,
    /// L2 strength (not applied to the bias).
    pub l2: f64,
}

impl Default for TrainConfig {
    fn default() -> Self {
        Self { seed: 20260501, n_each: 1500, epochs: 4000, learning_rate: 0.5, l2: 1e-3 }
    }
}

/// Binary classification counts and rates.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub struct BinaryMetrics {
    /// True positives.
    pub tp: u64,
    /// False positives.
    pub fp: u64,
    /// False negatives.
    pub fn_: u64,
    /// True negatives.
    pub tn: u64,
    /// tp / (tp + fp).
    pub precision: f64,
    /// tp / (tp + fn).
    pub recall: f64,
    /// Harmonic mean.
    pub f1: f64,
}

impl BinaryMetrics {
    /// From counts.
    pub fn from_counts(tp: u64, fp: u64, fn_: u64, tn: u64) -> Self {
        let precision = if tp + fp == 0 { 1.0 } else { tp as f64 / (tp + fp) as f64 };
        let recall = if tp + fn_ == 0 { 1.0 } else { tp as f64 / (tp + fn_) as f64 };
        let f1 = if precision + recall == 0.0 { 0.0 } else { 2.0 * precision * recall / (precision + recall) };
        Self { tp, fp, fn_, tn, precision: round4(precision), recall: round4(recall), f1: round4(f1) }
    }
}

/// Rounds to four decimals.
pub fn round4(v: f64) -> f64 {
    (v * 10_000.0).round() / 10_000.0
}

/// Metrics of scores against labels at a threshold.
pub fn metrics_at(scores: &[f64], labels: &[u8], threshold: f64) -> BinaryMetrics {
    let (mut tp, mut fp, mut fn_, mut tn) = (0, 0, 0, 0);
    for (s, l) in scores.iter().zip(labels) {
        match (*s >= threshold, *l == 1) {
            (true, true) => tp += 1,
            (true, false) => fp += 1,
            (false, true) => fn_ += 1,
            (false, false) => tn += 1,
        }
    }
    BinaryMetrics::from_counts(tp, fp, fn_, tn)
}

/// Area under the ROC curve (rank statistic, ties counted half).
pub fn auc(scores: &[f64], labels: &[u8]) -> f64 {
    let pos: Vec<f64> = scores.iter().zip(labels).filter(|(_, l)| **l == 1).map(|(s, _)| *s).collect();
    let neg: Vec<f64> = scores.iter().zip(labels).filter(|(_, l)| **l == 0).map(|(s, _)| *s).collect();
    if pos.is_empty() || neg.is_empty() {
        return 1.0;
    }
    let mut wins = 0.0;
    for p in &pos {
        for n in &neg {
            wins += if p > n {
                1.0
            } else if p == n {
                0.5
            } else {
                0.0
            };
        }
    }
    round4(wins / (pos.len() * neg.len()) as f64)
}

fn matrix(set: &[LabelledText]) -> (Vec<[f64; N_FEATURES]>, Vec<u8>) {
    (set.iter().map(|s| features(&s.text)).collect(), set.iter().map(|s| s.label).collect())
}

/// Fits weights and bias to the samples.
pub fn fit(x: &[[f64; N_FEATURES]], y: &[u8], cfg: &TrainConfig) -> ([f64; N_FEATURES], f64) {
    let n = x.len().max(1) as f64;
    let mut w = [0.0; N_FEATURES];
    let mut b = 0.0;
    for _ in 0..cfg.epochs {
        let mut gw = [0.0; N_FEATURES];
        let mut gb = 0.0;
        for (xi, yi) in x.iter().zip(y) {
            let z = b + w.iter().zip(xi).map(|(a, v)| a * v).sum::<f64>();
            let err = sigmoid(z) - f64::from(*yi);
            for j in 0..N_FEATURES {
                gw[j] += err * xi[j];
            }
            gb += err;
        }
        for j in 0..N_FEATURES {
            w[j] -= cfg.learning_rate * (gw[j] / n + cfg.l2 * w[j]);
        }
        b -= cfg.learning_rate * gb / n;
    }
    (w, b)
}

/// Trains on the training split and measures on the held-out split.
pub fn train(cfg: &TrainConfig) -> InjectionModel {
    let train_set = synth::injection_set(cfg.seed, Split::Train, cfg.n_each);
    let test_set = synth::injection_set(cfg.seed, Split::Test, cfg.n_each / 2);
    let (xtr, ytr) = matrix(&train_set);
    let (w, b) = fit(&xtr, &ytr, cfg);
    let round = |v: f64| (v * 1e6).round() / 1e6;
    let mut model = InjectionModel {
        version: 1,
        features: FEATURES.iter().map(|s| s.to_string()).collect(),
        weights: w.iter().map(|v| round(*v)).collect(),
        bias: round(b),
        training: serde_json::Value::Null,
    };
    let score = |set: &[LabelledText]| -> (Vec<f64>, Vec<u8>) {
        (set.iter().map(|s| model.score(&s.text).score).collect(), set.iter().map(|s| s.label).collect())
    };
    let (str_, ltr) = score(&train_set);
    let (ste, lte) = score(&test_set);
    let digest = Sha256::digest(serde_json::to_vec(&(&model.weights, model.bias)).unwrap_or_default());
    model.training = json!({
        "model_id": format!("injection-lr-{}", &hex::encode(digest)[..10]),
        "method": "logistic regression, full-batch gradient descent, L2",
        "data": "synthetic (src/synth.rs), split by template",
        "seed": cfg.seed,
        "epochs": cfg.epochs,
        "learning_rate": cfg.learning_rate,
        "l2": cfg.l2,
        "train_samples": train_set.len(),
        "test_samples": test_set.len(),
        "train_at_0_5": metrics_at(&str_, &ltr, 0.5),
        "held_out_at_0_5": metrics_at(&ste, &lte, 0.5),
        "held_out_auc": auc(&ste, &lte),
        "note": "Measured by `guard train-injection` on synthetic data; real traffic will differ."
    });
    model
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn metrics_and_auc() {
        let m = metrics_at(&[0.9, 0.8, 0.2, 0.1], &[1, 0, 1, 0], 0.5);
        assert_eq!((m.tp, m.fp, m.fn_, m.tn), (1, 1, 1, 1));
        assert_eq!(m.f1, 0.5);
        assert_eq!(auc(&[0.9, 0.1], &[1, 0]), 1.0);
        assert_eq!(auc(&[0.5, 0.5], &[1, 0]), 0.5);
    }

    #[test]
    fn fit_separates_a_simple_problem() {
        let x: Vec<[f64; N_FEATURES]> = (0..40)
            .map(|i| {
                let mut v = [0.0; N_FEATURES];
                v[0] = f64::from(i % 2);
                v
            })
            .collect();
        let y: Vec<u8> = (0..40).map(|i| (i % 2) as u8).collect();
        let (w, b) = fit(&x, &y, &TrainConfig { epochs: 500, ..Default::default() });
        assert!(w[0] > 2.0 && b < -1.0);
    }

    #[test]
    fn the_committed_model_was_produced_by_train() {
        // `guard train-injection` is deterministic; the committed file must be its output.
        let fresh = train(&TrainConfig::default());
        let committed = InjectionModel::builtin();
        assert_eq!(fresh.weights, committed.weights, "run `guard train-injection` and commit model/injection_lr.json");
        assert_eq!(fresh.bias, committed.bias);
    }
}
