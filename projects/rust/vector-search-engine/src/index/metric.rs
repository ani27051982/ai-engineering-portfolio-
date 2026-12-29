// Author: Animesh Kumar Dubey

//! Distance metrics. Every metric is expressed as a distance where smaller is closer,
//! so the graph code never needs to know which one it is using.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// How two vectors are compared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Metric {
    /// Cosine similarity. Vectors are L2 normalised when they are stored (and queries when
    /// they are searched), so the distance is `1 - dot(a, b)`.
    Cosine,
    /// Inner product, for embeddings trained for it. Distance is `-dot(a, b)`.
    Dot,
    /// Euclidean distance. The graph uses the squared distance internally.
    L2,
}

impl Metric {
    /// Stable one byte code used in snapshots.
    pub fn code(self) -> u8 {
        match self {
            Metric::Cosine => 0,
            Metric::Dot => 1,
            Metric::L2 => 2,
        }
    }

    /// Inverse of [`Metric::code`].
    pub fn from_code(code: u8) -> Option<Self> {
        match code {
            0 => Some(Metric::Cosine),
            1 => Some(Metric::Dot),
            2 => Some(Metric::L2),
            _ => None,
        }
    }

    /// Prepares a vector for storage or search: normalises it for cosine, leaves it as
    /// it is otherwise. A zero vector stays zero.
    pub fn prepare(self, v: &mut [f32]) {
        if self == Metric::Cosine {
            normalize(v);
        }
    }

    /// Whether distances between vectors as long as `v` fit in an `f32`. Cosine takes any
    /// finite vector, because it is normalised first.
    pub fn accepts(self, v: &[f32]) -> bool {
        self == Metric::Cosine || squared_norm(v) <= f64::from(f32::MAX) / 4.0
    }

    /// Internal distance between two prepared vectors; smaller is closer.
    #[inline]
    pub fn distance(self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            Metric::Cosine => 1.0 - dot(a, b),
            Metric::Dot => -dot(a, b),
            Metric::L2 => squared_l2(a, b),
        }
    }

    /// Converts an internal distance to the similarity reported to callers (higher is
    /// better): cosine similarity, inner product, or the negated Euclidean distance.
    pub fn score(self, distance: f32) -> f32 {
        let distance = finite(distance);
        match self {
            Metric::Cosine => 1.0 - distance,
            Metric::Dot => -distance,
            Metric::L2 => -distance.max(0.0).sqrt(),
        }
    }

    /// Converts an internal distance to the distance reported to callers (lower is
    /// better): cosine distance, negated inner product, or Euclidean distance.
    pub fn reported_distance(self, distance: f32) -> f32 {
        let distance = finite(distance);
        match self {
            Metric::L2 => distance.max(0.0).sqrt(),
            _ => distance,
        }
    }
}

impl fmt::Display for Metric {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Metric::Cosine => "cosine",
            Metric::Dot => "dot",
            Metric::L2 => "l2",
        })
    }
}

impl FromStr for Metric {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "cosine" => Ok(Metric::Cosine),
            "dot" | "ip" | "inner_product" => Ok(Metric::Dot),
            "l2" | "euclidean" => Ok(Metric::L2),
            other => Err(format!("unknown metric {other:?} (expected cosine, dot or l2)")),
        }
    }
}

/// Inner product. Written as eight independent accumulators so the compiler vectorises
/// it without `unsafe` or target specific intrinsics.
#[inline]
pub fn dot(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    let mut acc = [0.0f32; 8];
    let chunks_a = a.chunks_exact(8);
    let chunks_b = b.chunks_exact(8);
    let rem_a = chunks_a.remainder();
    let rem_b = chunks_b.remainder();
    for (x, y) in chunks_a.zip(chunks_b) {
        for i in 0..8 {
            acc[i] += x[i] * y[i];
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in rem_a.iter().zip(rem_b) {
        sum += x * y;
    }
    sum
}

/// Squared Euclidean distance, vectorised like [`dot`].
#[inline]
pub fn squared_l2(a: &[f32], b: &[f32]) -> f32 {
    debug_assert_eq!(a.len(), b.len());
    let mut acc = [0.0f32; 8];
    let chunks_a = a.chunks_exact(8);
    let chunks_b = b.chunks_exact(8);
    let rem_a = chunks_a.remainder();
    let rem_b = chunks_b.remainder();
    for (x, y) in chunks_a.zip(chunks_b) {
        for i in 0..8 {
            let d = x[i] - y[i];
            acc[i] += d * d;
        }
    }
    let mut sum: f32 = acc.iter().sum();
    for (x, y) in rem_a.iter().zip(rem_b) {
        let d = x - y;
        sum += d * d;
    }
    sum
}

/// JSON has no infinity or NaN; distances that overflow are reported as the largest `f32`.
fn finite(distance: f32) -> f32 {
    if distance.is_nan() { f32::MAX } else { distance.clamp(-f32::MAX, f32::MAX) }
}

fn squared_norm(v: &[f32]) -> f64 {
    v.iter().map(|x| f64::from(*x) * f64::from(*x)).sum()
}

/// L2 normalises a vector in place; a zero vector is left unchanged. The norm is computed
/// in `f64`, so components near the limits of `f32` neither overflow nor vanish.
pub fn normalize(v: &mut [f32]) {
    let norm = squared_norm(v).sqrt();
    if norm > 0.0 {
        for x in v.iter_mut() {
            *x = (f64::from(*x) / norm) as f32;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn naive_dot(a: &[f32], b: &[f32]) -> f32 {
        a.iter().zip(b).map(|(x, y)| x * y).sum()
    }

    #[test]
    fn dot_matches_naive_for_odd_lengths() {
        for len in [0, 1, 7, 8, 9, 17, 33] {
            let a: Vec<f32> = (0..len).map(|i| i as f32 * 0.5 - 3.0).collect();
            let b: Vec<f32> = (0..len).map(|i| 1.0 - i as f32 * 0.25).collect();
            assert!((dot(&a, &b) - naive_dot(&a, &b)).abs() < 1e-3, "len {len}");
        }
    }

    #[test]
    fn squared_l2_matches_definition() {
        let a = [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0];
        let b = [9.0, 8.0, 7.0, 6.0, 5.0, 4.0, 3.0, 2.0, 1.0];
        let expected: f32 = a.iter().zip(&b).map(|(x, y)| (x - y) * (x - y)).sum();
        assert_eq!(squared_l2(&a, &b), expected);
    }

    #[test]
    fn cosine_distance_of_parallel_vectors_is_zero() {
        let mut a = vec![3.0, 4.0];
        let mut b = vec![6.0, 8.0];
        Metric::Cosine.prepare(&mut a);
        Metric::Cosine.prepare(&mut b);
        assert!(Metric::Cosine.distance(&a, &b).abs() < 1e-6);
        assert!((Metric::Cosine.score(0.0) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn scores_order_like_distances() {
        for m in [Metric::Cosine, Metric::Dot, Metric::L2] {
            assert!(m.score(0.1) > m.score(0.5), "{m}");
        }
        assert_eq!(Metric::L2.reported_distance(4.0), 2.0);
        assert_eq!(Metric::L2.score(4.0), -2.0);
    }

    #[test]
    fn metric_round_trips_through_code_and_string() {
        for m in [Metric::Cosine, Metric::Dot, Metric::L2] {
            assert_eq!(Metric::from_code(m.code()), Some(m));
            assert_eq!(m.to_string().parse::<Metric>().unwrap(), m);
        }
        assert!("manhattan".parse::<Metric>().is_err());
        assert_eq!(Metric::from_code(9), None);
    }

    #[test]
    fn zero_vector_normalises_to_zero() {
        let mut v = vec![0.0; 4];
        normalize(&mut v);
        assert_eq!(v, vec![0.0; 4]);
    }
}
