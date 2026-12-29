// Author: Animesh Kumar Dubey

//! Reversible redaction. A [`Vault`] lives for one request: every value replaced in the
//! prompt gets a placeholder such as `[EMAIL_1]` (the same value always gets the same
//! placeholder, so the model can still tell two addresses apart), and the reply can be
//! de-tokenised for the caller with [`Vault::restore`]. Values never leave the process:
//! the vault is dropped with the request and is never logged or sent to Kafka.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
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
    literal: HashSet<String>,
}

impl Vault {
    /// An empty vault.
    pub fn new() -> Self {
        Self::default()
    }

    /// Keeps the placeholders already written in `text` out of use, so that a literal
    /// `[EMAIL_1]` in the prompt is not mistaken for a replaced value in the reply.
    pub fn keep_literals(&mut self, text: &str) {
        if text.contains('[') {
            self.literal.extend(PLACEHOLDER.find_iter(text).map(|m| m.as_str().to_string()));
        }
    }

    /// The placeholder for `value`, creating one if needed.
    pub fn placeholder(&mut self, kind: EntityKind, value: &str) -> String {
        if let Some(p) = self.by_value.get(&(kind, value.to_string())) {
            return p.clone();
        }
        let n = self.counters.entry(kind).or_insert(0);
        let p = loop {
            *n += 1;
            let p = format!("[{}_{}]", kind.label(), n);
            if !self.literal.contains(&p) {
                break p;
            }
        };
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
    let (mut texts, applied) = apply_parts(&[text], findings, vault, action_for);
    (texts.pop().unwrap_or_default(), applied.into_iter().map(|(_, a)| a).collect())
}

/// [`apply`] for a text that comes in parts. The findings are positions in the parts put
/// together without anything in between; a value that spans parts is replaced in the first
/// of them and removed from the others. Returns the new parts, and for each finding the
/// part it starts in with its range there.
pub fn apply_parts(
    parts: &[&str],
    findings: &[Finding],
    vault: &mut Vault,
    action_for: impl Fn(EntityKind) -> Action,
) -> (Vec<String>, Vec<(usize, Applied)>) {
    let whole: Cow<'_, str> = match parts {
        [one] => Cow::Borrowed(*one),
        _ => Cow::Owned(parts.concat()),
    };
    let mut ends = Vec::with_capacity(parts.len());
    let mut total = 0;
    for p in parts {
        total += p.len();
        ends.push(total);
    }
    let mut out = vec![String::with_capacity(whole.len() / parts.len().max(1) + 16)];
    let mut applied = Vec::with_capacity(findings.len());
    // Copies the original up to `to`, or steps over it; a new part starts where one ends.
    let mut pos = 0;
    let mut advance = |out: &mut Vec<String>, to: usize, copy: bool| {
        loop {
            while out.len() < ends.len() && pos == ends[out.len() - 1] {
                out.push(String::new());
            }
            if pos >= to {
                break;
            }
            let upto = to.min(ends[out.len() - 1]);
            if copy {
                out.last_mut().expect("one part").push_str(&whole[pos..upto]);
            }
            pos = upto;
        }
    };
    for f in findings {
        let action = action_for(f.kind);
        let part = ends.iter().position(|&e| f.start < e).unwrap_or(0);
        let from = if part == 0 { 0 } else { ends[part - 1] };
        let replacement = match action {
            Action::Redact => Some(vault.placeholder(f.kind, &whole[f.start..f.end])),
            Action::Mask => Some(mask(f.kind)),
            Action::Allow | Action::Block => None,
        };
        if let Some(r) = &replacement {
            advance(&mut out, f.start, true);
            out[part].push_str(r);
            advance(&mut out, f.end, false);
        }
        let end = f.end.min(ends[part]) - from;
        applied.push((part, Applied { kind: f.kind, rule: f.rule, action, start: f.start - from, end, replacement }));
    }
    advance(&mut out, whole.len(), true);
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
    fn a_value_over_several_parts_is_replaced_once() {
        let parts = ["", "Card 4111 11", "11 1111", " 1111 for ana@example.org", "", ", bye"];
        let found = pii::scan(&parts.concat());
        let (texts, applied) = apply_parts(&parts, &found, &mut Vault::new(), |_| Action::Redact);
        assert_eq!(texts, ["", "Card [CARD_1]", "", " for [EMAIL_1]", "", ", bye"]);
        assert_eq!(applied.iter().map(|(p, a)| (*p, a.start, a.end)).collect::<Vec<_>>(), [(1, 5, 12), (3, 10, 25)]);
        let (texts, _) = apply_parts(&parts, &found, &mut Vault::new(), |_| Action::Block);
        assert_eq!(texts, parts, "blocked text stays as it is");
        assert_eq!(apply_parts(&["a", ""], &[], &mut Vault::new(), |_| Action::Mask).0, ["a", ""]);
    }

    #[test]
    fn literal_placeholders_in_the_prompt_are_not_reused() {
        let text = "the token [EMAIL_1] stays. My mail is ana@example.org";
        let mut v = Vault::new();
        v.keep_literals(text);
        let (red, _) = apply(text, &pii::scan(text), &mut v, |_| Action::Redact);
        assert_eq!(red, "the token [EMAIL_1] stays. My mail is [EMAIL_2]");
        assert_eq!(v.restore(&red), text);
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
