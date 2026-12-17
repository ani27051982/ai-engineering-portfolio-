// Author: Animesh Kumar Dubey

//! Metadata filters for filtered search.
//!
//! Each stored vector carries a JSON object of metadata. A [`Filter`] is a small boolean
//! expression over it, written as externally tagged JSON:
//!
//! ```json
//! {"and": [
//!   {"eq": {"key": "team", "value": "payments"}},
//!   {"range": {"key": "year", "gte": 2024}},
//!   {"not": {"in": {"key": "status", "values": ["draft", "retired"]}}}
//! ]}
//! ```
//!
//! `eq` and `in` compare JSON values exactly; when the metadata value is an array, they
//! match if any element matches (so `tags` arrays work). `range` applies to numbers only.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Metadata attached to a vector: a JSON object.
pub type Metadata = Map<String, Value>;

/// Maximum nesting depth of a filter, to bound the cost of evaluating one.
pub const MAX_FILTER_DEPTH: usize = 8;
/// Maximum number of clauses (leaves) in a filter.
pub const MAX_FILTER_CLAUSES: usize = 64;

/// A boolean expression over metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Filter {
    /// `metadata[key] == value` (or contains it, for arrays).
    Eq {
        /// Metadata key.
        key: String,
        /// Value to compare with.
        value: Value,
    },
    /// `metadata[key]` equals one of `values` (or, for arrays, contains one of them).
    In {
        /// Metadata key.
        key: String,
        /// Accepted values.
        values: Vec<Value>,
    },
    /// Numeric range; every bound that is given must hold.
    Range {
        /// Metadata key.
        key: String,
        /// Inclusive lower bound.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gte: Option<f64>,
        /// Exclusive lower bound.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        gt: Option<f64>,
        /// Inclusive upper bound.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lte: Option<f64>,
        /// Exclusive upper bound.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lt: Option<f64>,
    },
    /// The key is present (with any value but null).
    Exists {
        /// Metadata key.
        key: String,
    },
    /// Every sub-filter matches.
    And(Vec<Filter>),
    /// At least one sub-filter matches.
    Or(Vec<Filter>),
    /// The sub-filter does not match.
    Not(Box<Filter>),
}

impl Filter {
    /// Convenience constructor for an equality clause.
    pub fn eq(key: impl Into<String>, value: impl Into<Value>) -> Self {
        Filter::Eq { key: key.into(), value: value.into() }
    }

    /// Evaluates the filter against a metadata object.
    pub fn matches(&self, meta: &Metadata) -> bool {
        match self {
            Filter::Eq { key, value } => meta.get(key).is_some_and(|v| value_matches(v, value)),
            Filter::In { key, values } => {
                meta.get(key).is_some_and(|v| values.iter().any(|want| value_matches(v, want)))
            }
            Filter::Range { key, gte, gt, lte, lt } => match meta.get(key).and_then(Value::as_f64) {
                Some(x) => {
                    gte.is_none_or(|b| x >= b)
                        && gt.is_none_or(|b| x > b)
                        && lte.is_none_or(|b| x <= b)
                        && lt.is_none_or(|b| x < b)
                }
                None => false,
            },
            Filter::Exists { key } => meta.get(key).is_some_and(|v| !v.is_null()),
            Filter::And(fs) => fs.iter().all(|f| f.matches(meta)),
            Filter::Or(fs) => fs.iter().any(|f| f.matches(meta)),
            Filter::Not(f) => !f.matches(meta),
        }
    }

    /// Checks the size limits and that every clause is well formed.
    pub fn validate(&self) -> Result<(), String> {
        let mut clauses = 0;
        self.validate_inner(1, &mut clauses)
    }

    fn validate_inner(&self, depth: usize, clauses: &mut usize) -> Result<(), String> {
        if depth > MAX_FILTER_DEPTH {
            return Err(format!("filter is nested deeper than {MAX_FILTER_DEPTH} levels"));
        }
        match self {
            Filter::And(fs) | Filter::Or(fs) => {
                if fs.is_empty() {
                    return Err("and/or need at least one sub-filter".into());
                }
                for f in fs {
                    f.validate_inner(depth + 1, clauses)?;
                }
                Ok(())
            }
            Filter::Not(f) => f.validate_inner(depth + 1, clauses),
            leaf => {
                *clauses += 1;
                if *clauses > MAX_FILTER_CLAUSES {
                    return Err(format!("filter has more than {MAX_FILTER_CLAUSES} clauses"));
                }
                match leaf {
                    Filter::Eq { key, .. } | Filter::Exists { key } if key.is_empty() => {
                        Err("filter key must not be empty".into())
                    }
                    Filter::In { key, values } => {
                        if key.is_empty() {
                            Err("filter key must not be empty".into())
                        } else if values.is_empty() {
                            Err(format!("`in` on {key:?} needs at least one value"))
                        } else {
                            Ok(())
                        }
                    }
                    Filter::Range { key, gte, gt, lte, lt } => {
                        if key.is_empty() {
                            Err("filter key must not be empty".into())
                        } else if gte.is_none() && gt.is_none() && lte.is_none() && lt.is_none() {
                            Err(format!("range on {key:?} needs at least one bound"))
                        } else {
                            Ok(())
                        }
                    }
                    _ => Ok(()),
                }
            }
        }
    }
}

fn value_matches(actual: &Value, wanted: &Value) -> bool {
    if scalar_eq(actual, wanted) {
        return true;
    }
    match actual {
        Value::Array(items) => items.iter().any(|item| scalar_eq(item, wanted)),
        _ => false,
    }
}

/// Equality that treats `2` and `2.0` as equal.
fn scalar_eq(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Number(x), Value::Number(y)) => x.as_f64() == y.as_f64(),
        _ => a == b,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn meta(v: Value) -> Metadata {
        v.as_object().cloned().unwrap()
    }

    #[test]
    fn eq_in_range_exists() {
        let m = meta(json!({"team": "payments", "year": 2024, "tags": ["kafka", "ops"], "x": null}));
        assert!(Filter::eq("team", "payments").matches(&m));
        assert!(!Filter::eq("team", "search").matches(&m));
        assert!(Filter::eq("year", 2024.0).matches(&m));
        assert!(Filter::eq("tags", "ops").matches(&m));
        assert!(Filter::In { key: "team".into(), values: vec![json!("a"), json!("payments")] }.matches(&m));
        let r = |gte, lt| Filter::Range { key: "year".into(), gte, gt: None, lte: None, lt };
        assert!(r(Some(2024.0), None).matches(&m));
        assert!(!r(None, Some(2024.0)).matches(&m));
        assert!(Filter::Exists { key: "team".into() }.matches(&m));
        assert!(!Filter::Exists { key: "x".into() }.matches(&m));
        assert!(!Filter::Exists { key: "missing".into() }.matches(&m));
        assert!(!Filter::Range { key: "team".into(), gte: Some(0.0), gt: None, lte: None, lt: None }.matches(&m));
    }

    #[test]
    fn boolean_combinators() {
        let m = meta(json!({"a": 1, "b": "x"}));
        let f = Filter::And(vec![Filter::eq("a", 1), Filter::Not(Box::new(Filter::eq("b", "y")))]);
        assert!(f.matches(&m));
        let g = Filter::Or(vec![Filter::eq("a", 2), Filter::eq("b", "x")]);
        assert!(g.matches(&m));
        assert!(!Filter::Not(Box::new(g)).matches(&m));
    }

    #[test]
    fn parses_from_json_syntax() {
        let f: Filter = serde_json::from_value(json!({
            "and": [
                {"eq": {"key": "team", "value": "payments"}},
                {"range": {"key": "year", "gte": 2024}},
                {"not": {"in": {"key": "status", "values": ["draft"]}}}
            ]
        }))
        .unwrap();
        f.validate().unwrap();
        assert!(f.matches(&meta(json!({"team": "payments", "year": 2025, "status": "live"}))));
        assert!(!f.matches(&meta(json!({"team": "payments", "year": 2025, "status": "draft"}))));
        let back = serde_json::to_value(&f).unwrap();
        assert_eq!(serde_json::from_value::<Filter>(back).unwrap(), f);
    }

    #[test]
    fn rejects_unknown_fields_and_bad_shapes() {
        assert!(serde_json::from_value::<Filter>(json!({"eq": {"key": "a", "value": 1, "x": 2}})).is_err());
        assert!(serde_json::from_value::<Filter>(json!({"like": {"key": "a"}})).is_err());
        assert!(Filter::And(vec![]).validate().is_err());
        assert!(Filter::In { key: "a".into(), values: vec![] }.validate().is_err());
        assert!(Filter::Range { key: "a".into(), gte: None, gt: None, lte: None, lt: None }.validate().is_err());
        assert!(Filter::eq("", 1).validate().is_err());
    }

    #[test]
    fn depth_and_clause_limits() {
        let mut f = Filter::eq("a", 1);
        for _ in 0..MAX_FILTER_DEPTH {
            f = Filter::Not(Box::new(f));
        }
        assert!(f.validate().is_err());
        let wide = Filter::Or((0..=MAX_FILTER_CLAUSES).map(|i| Filter::eq("a", i)).collect());
        assert!(wide.validate().is_err());
    }
}
