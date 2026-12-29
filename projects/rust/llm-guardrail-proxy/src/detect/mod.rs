// Author: Animesh Kumar Dubey

//! Detectors: personal data and secrets ([`pii`]), prompt injection ([`injection`]) and
//! denied topics ([`topics`]), all matching on a normalised copy of the text
//! ([`normalise`]). Detectors only find things; what happens to a finding
//! (redact, mask, block, allow) is the policy's decision, see [`crate::guard`].

pub mod checksum;
pub mod injection;
pub mod normalise;
pub mod pii;
pub mod topics;

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// The kinds of sensitive data the PII detector reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EntityKind {
    /// E-mail address.
    Email,
    /// Telephone number (international, North American, Indian mobile, UK style).
    Phone,
    /// Payment card number (network prefix and Luhn).
    Card,
    /// International bank account number (country length and mod 97).
    Iban,
    /// Indian permanent account number.
    Pan,
    /// Indian Aadhaar number (Verhoeff).
    Aadhaar,
    /// US Social Security number.
    Ssn,
    /// IPv4 or IPv6 address.
    Ip,
    /// API key, token, password assignment, private key or URL credentials.
    Secret,
}

impl EntityKind {
    /// Every kind, in a fixed order.
    pub const ALL: [EntityKind; 9] = [
        EntityKind::Email,
        EntityKind::Phone,
        EntityKind::Card,
        EntityKind::Iban,
        EntityKind::Pan,
        EntityKind::Aadhaar,
        EntityKind::Ssn,
        EntityKind::Ip,
        EntityKind::Secret,
    ];

    /// Lower case name, as in policies and metrics.
    pub fn as_str(self) -> &'static str {
        match self {
            EntityKind::Email => "email",
            EntityKind::Phone => "phone",
            EntityKind::Card => "card",
            EntityKind::Iban => "iban",
            EntityKind::Pan => "pan",
            EntityKind::Aadhaar => "aadhaar",
            EntityKind::Ssn => "ssn",
            EntityKind::Ip => "ip",
            EntityKind::Secret => "secret",
        }
    }

    /// Upper case label used in placeholders (`[EMAIL_1]`) and masks.
    pub fn label(self) -> &'static str {
        match self {
            EntityKind::Email => "EMAIL",
            EntityKind::Phone => "PHONE",
            EntityKind::Card => "CARD",
            EntityKind::Iban => "IBAN",
            EntityKind::Pan => "PAN",
            EntityKind::Aadhaar => "AADHAAR",
            EntityKind::Ssn => "SSN",
            EntityKind::Ip => "IP",
            EntityKind::Secret => "SECRET",
        }
    }

    /// Parses a lower case name.
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.as_str() == s)
    }

    /// When two findings overlap, the one with the lower rank wins (a card number that
    /// is also a plausible phone number is reported as a card).
    pub fn rank(self) -> u8 {
        match self {
            EntityKind::Secret => 0,
            EntityKind::Iban => 1, // the digits in the middle of an IBAN can look like a card
            EntityKind::Card => 2,
            EntityKind::Aadhaar => 3,
            EntityKind::Ssn => 4,
            EntityKind::Pan => 5,
            EntityKind::Email => 6,
            EntityKind::Ip => 7,
            EntityKind::Phone => 8,
        }
    }
}

impl std::fmt::Display for EntityKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One detected entity: a byte range of the scanned text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Finding {
    /// What it is.
    pub kind: EntityKind,
    /// Which rule found it (`luhn`, `aws_access_key_id`, `nanp` ...).
    pub rule: &'static str,
    /// Byte offset of the first character.
    pub start: usize,
    /// Byte offset after the last character.
    pub end: usize,
}

impl Finding {
    /// Length in bytes.
    pub fn len(&self) -> usize {
        self.end - self.start
    }

    /// Whether the range is empty.
    pub fn is_empty(&self) -> bool {
        self.end == self.start
    }

    /// Whether two findings share at least one byte.
    pub fn overlaps(&self, other: &Finding) -> bool {
        self.start < other.end && other.start < self.end
    }
}

/// Keeps the best of overlapping findings (lowest [`EntityKind::rank`], then longest,
/// then leftmost) and returns the rest sorted by position.
pub fn resolve_overlaps(mut candidates: Vec<Finding>) -> Vec<Finding> {
    candidates.sort_by_key(|f| (f.kind.rank(), std::cmp::Reverse(f.len()), f.start));
    // By start; those kept do not overlap, so only the neighbours can overlap a new one.
    let mut kept: BTreeMap<usize, Finding> = BTreeMap::new();
    for c in candidates {
        let before = kept.range(..=c.start).next_back();
        let after = kept.range(c.start..).next();
        if !before.into_iter().chain(after).any(|(_, k)| k.overlaps(&c)) {
            kept.insert(c.start, c);
        }
    }
    kept.into_values().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(kind: EntityKind, start: usize, end: usize) -> Finding {
        Finding { kind, rule: "t", start, end }
    }

    #[test]
    fn kinds_round_trip_through_their_names() {
        for k in EntityKind::ALL {
            assert_eq!(EntityKind::parse(k.as_str()), Some(k));
            assert_eq!(k.label().to_lowercase(), k.as_str());
        }
        assert_eq!(EntityKind::parse("passport"), None);
    }

    #[test]
    fn overlaps_keep_the_stronger_kind_then_the_longer_span() {
        let out = resolve_overlaps(vec![
            f(EntityKind::Phone, 0, 19),
            f(EntityKind::Card, 0, 19),
            f(EntityKind::Email, 30, 40),
        ]);
        assert_eq!(out.iter().map(|x| x.kind).collect::<Vec<_>>(), [EntityKind::Card, EntityKind::Email]);
        let out = resolve_overlaps(vec![f(EntityKind::Phone, 5, 10), f(EntityKind::Phone, 0, 12)]);
        assert_eq!(out, vec![f(EntityKind::Phone, 0, 12)]);
        assert!(!f(EntityKind::Ip, 0, 5).overlaps(&f(EntityKind::Ip, 5, 9)));
    }

    #[test]
    fn a_text_full_of_findings_does_not_take_quadratic_time() {
        // What one 4 MiB request can hold; comparing all pairs would take minutes here.
        let many: Vec<Finding> = (0..200_000).map(|i| f(EntityKind::Ip, 10 * i, 10 * i + 8)).collect();
        let started = std::time::Instant::now();
        assert_eq!(resolve_overlaps(many.clone()), many);
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "{:?}", started.elapsed());
    }
}
