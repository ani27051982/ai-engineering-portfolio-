// Author: Animesh Kumar Dubey

//! Reversible redaction. A [`Vault`] lives for one request: every value replaced in the
//! prompt gets a placeholder such as `[EMAIL_1]` (the same value always gets the same
//! placeholder, so the model can still tell two addresses apart), and the reply can be
//! de-tokenised for the caller with [`Vault::restore`]. Values never leave the process:
//! the vault is dropped with the request and is never logged or sent to Kafka.

use std::collections::HashMap;
use std::sync::LazyLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::detect::{EntityKind, Finding};

/// What to do with a finding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Leave the text as it is (the finding is still recorded).
    Allow,
    /// Replace with a reversible placeholder (`[EMAIL_1]`).
    Redact,
    /// Replace with an irreversible mask (`[REDACTED:EMAIL]`).
    Mask,
    /// Refuse the request or stop the reply.
    Block,
}

impl Action {
    /// Lower case name.
    pub fn as_str(self) -> &'static str {
        match self {
            Action::Allow => "allow",
            Action::Redact => "redact",
            Action::Mask => "mask",
            Action::Block => "block",
        }
    }
}

/// Placeholders produced by [`Vault`]: `[KIND_n]`.
pub static PLACEHOLDER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\[(EMAIL|PHONE|CARD|IBAN|PAN|AADHAAR|SSN|IP|SECRET)_(\d{1,4})\]").expect("placeholder pattern")
});

/// The irreversible mask for a kind.
pub fn mask(kind: EntityKind) -> String {
    format!("[REDACTED:{}]", kind.label())
}

/// Per-request store of replaced values.
#[derive(Debug, Default, Clone)]
pub struct Vault {
    by_placeholder: HashMap<String, String>,
    by_value: HashMap<(EntityKind, String), String>,
    counters: HashMap<EntityKind, usize>,
}

impl Vault {
    /// An empty vault.
    pub fn new() -> Self {
        Self::default()
    }

    /// The placeholder for `value`, creating one if needed.
    pub fn placeholder(&mut self, kind: EntityKind, value: &str) -> String {
        if let Some(p) = self.by_value.get(&(kind, value.to_string())) {
            return p.clone();
        }
        let n = self.counters.entry(kind).or_insert(0);
        *n += 1;
        let p = format!("[{}_{}]", kind.label(), n);
        self.by_placeholder.insert(p.clone(), value.to_string());
        self.by_value.insert((kind, value.to_string()), p.clone());
        p
    }

    /// Number of distinct values held.
    pub fn len(&self) -> usize {
        self.by_placeholder.len()
    }

    /// Whether nothing was replaced.
    pub fn is_empty(&self) -> bool {
        self.by_placeholder.is_empty()
    }

    /// Replaces every known placeholder in `text` with its original value; unknown
    /// placeholders (made up by the model) are left alone.
    pub fn restore(&self, text: &str) -> String {
        if self.is_empty() || !text.contains('[') {
            return text.to_string();
        }
        PLACEHOLDER
            .replace_all(text, |c: &regex::Captures<'_>| {
                self.by_placeholder.get(&c[0]).cloned().unwrap_or_else(|| c[0].to_string())
            })
            .into_owned()
    }
}

/// A finding with the action that was taken.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Applied {
    /// Kind.
    pub kind: EntityKind,
    /// Rule that found it.
    pub rule: &'static str,
    /// Action taken.
    pub action: Action,
    /// Byte range in the original text.
    pub start: usize,
    /// End of the range.
    pub end: usize,
    /// The replacement text (placeholder or mask), when replaced.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub replacement: Option<String>,
}

/// Applies `action_for` to every finding of `text` (sorted, non-overlapping) and returns
/// the new text with what was done. `Block` leaves the text unchanged; the caller
/// decides what blocking means.
pub fn apply(
    text: &str,
    findings: &[Finding],
    vault: &mut Vault,
    action_for: impl Fn(EntityKind) -> Action,
) -> (String, Vec<Applied>) {
    let mut out = String::with_capacity(text.len());
    let mut applied = Vec::with_capacity(findings.len());
    let mut pos = 0;
    for f in findings {
        let action = action_for(f.kind);
        let replacement = match action {
            Action::Redact => Some(vault.placeholder(f.kind, &text[f.start..f.end])),
            Action::Mask => Some(mask(f.kind)),
            Action::Allow | Action::Block => None,
        };
        if let Some(r) = &replacement {
            out.push_str(&text[pos..f.start]);
            out.push_str(r);
            pos = f.end;
        }
        applied.push(Applied { kind: f.kind, rule: f.rule, action, start: f.start, end: f.end, replacement });
    }
    out.push_str(&text[pos..]);
    (out, applied)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::detect::pii;

    #[test]
    fn same_value_same_placeholder_and_restore_round_trips() {
        let text = "Mail ana@example.org, cc bo@example.org, then ana@example.org again.";
        let mut v = Vault::new();
        let (red, applied) = apply(text, &pii::scan(text), &mut v, |_| Action::Redact);
        assert_eq!(red, "Mail [EMAIL_1], cc [EMAIL_2], then [EMAIL_1] again.");
        assert_eq!(applied.len(), 3);
        assert_eq!(v.len(), 2);
        assert_eq!(v.restore(&red), text);
        assert_eq!(v.restore("unknown [EMAIL_9] stays"), "unknown [EMAIL_9] stays");
    }

    #[test]
    fn mask_allow_and_block_per_kind() {
        let text = "card 4111 1111 1111 1111 and ip 10.0.0.1 and mail a.b@example.com";
        let mut v = Vault::new();
        let (red, applied) = apply(text, &pii::scan(text), &mut v, |k| match k {
            EntityKind::Card => Action::Block,
            EntityKind::Ip => Action::Allow,
            _ => Action::Mask,
        });
        assert_eq!(red, "card 4111 1111 1111 1111 and ip 10.0.0.1 and mail [REDACTED:EMAIL]");
        assert_eq!(applied.iter().map(|a| a.action).collect::<Vec<_>>(), [Action::Block, Action::Allow, Action::Mask]);
        assert!(v.is_empty(), "masks are not reversible");
    }

    #[test]
    fn placeholders_do_not_look_like_pii() {
        let mut v = Vault::new();
        let p = v.placeholder(EntityKind::Card, "4111111111111111");
        assert!(pii::scan(&format!("value {p}")).is_empty());
        assert!(PLACEHOLDER.is_match(&p));
    }
}
