// Author: Animesh Kumar Dubey

//! The output scanner for streamed replies: a sliding window that masks or blocks PII
//! and secrets before their bytes reach the caller, even when a value is split across
//! many chunks.
//!
//! Incoming text is appended to a pending buffer. Only text more than `holdback` bytes
//! behind the newest byte is released, and the release point is moved back to the start
//! of any finding (or placeholder) that crosses it, so a value is always released whole,
//! masked, or not at all. Detection runs over the last `holdback` bytes already released
//! plus the pending text, so rules that need context before the value (`password = ...`)
//! still fire; findings that lie entirely in released text are ignored. A finding whose
//! action is `block` stops the stream at once, before any of it is released.

use std::sync::Arc;

use crate::detect::pii;
use crate::guard::FindingRecord;
use crate::policy::CompiledPolicy;
use crate::redact::{self, Action, Vault};

/// A span to rewrite: start, end, and the action with its finding index (None for a placeholder).
type Span = (usize, usize, Option<(Action, usize)>);

/// Default bytes held back: longer than any single entity the detectors report.
pub const DEFAULT_HOLDBACK: usize = 128;

/// The window is scanned only when at least this many bytes beyond the hold-back are
/// waiting: nothing could be released earlier anyway, and scanning on every 3-byte
/// token would multiply the work. Text therefore reaches the caller in steps of about
/// this size, `holdback` bytes behind the provider.
pub const RELEASE_STEP: usize = 32;

/// The stream must stop.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Blocked {
    /// The finding that stopped it.
    pub finding: FindingRecord,
}

/// Scanner state for one streamed text (one choice or one content block).
#[derive(Debug)]
pub struct StreamScanner {
    policy: Arc<CompiledPolicy>,
    vault: Arc<Vault>,
    holdback: usize,
    pending: String,
    context: String,
    released_bytes: usize,
    findings: Vec<FindingRecord>,
    blocked: bool,
    step: usize,
}

fn floor_boundary(s: &str, mut i: usize) -> usize {
    i = i.min(s.len());
    while !s.is_char_boundary(i) {
        i -= 1;
    }
    i
}

impl StreamScanner {
    /// A scanner for `policy`'s output rules; `vault` restores placeholders when the
    /// policy says so.
    pub fn new(policy: Arc<CompiledPolicy>, vault: Arc<Vault>, holdback: usize) -> Self {
        Self {
            policy,
            vault,
            holdback: holdback.max(16),
            pending: String::new(),
            context: String::new(),
            released_bytes: 0,
            findings: Vec::new(),
            blocked: false,
            step: 0,
        }
    }

    /// Scans only once `step` bytes beyond the hold-back are waiting (see
    /// [`RELEASE_STEP`]); 0 scans on every push.
    pub fn with_release_step(mut self, step: usize) -> Self {
        self.step = step;
        self
    }

    /// Findings so far (positions are offsets in the whole streamed text).
    pub fn findings(&self) -> &[FindingRecord] {
        &self.findings
    }

    /// Bytes waiting in the window.
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Adds `delta`; returns the text that may be sent now (possibly empty).
    pub fn push(&mut self, delta: &str) -> Result<String, Blocked> {
        self.pending.push_str(delta);
        if self.step > 0 && !self.blocked && self.pending.len() < self.holdback + self.step {
            return Ok(String::new());
        }
        self.release(false)
    }

    /// Ends the text: releases everything that is left.
    pub fn finish(&mut self) -> Result<String, Blocked> {
        self.release(true)
    }

    fn release(&mut self, all: bool) -> Result<String, Blocked> {
        if self.blocked {
            return Ok(String::new());
        }
        let spec = &self.policy.spec;
        let offset = self.context.len();
        let window = format!("{}{}", self.context, self.pending);
        // (start, end, action, kind index) in pending coordinates.
        let mut spans: Vec<Span> = Vec::new();
        let mut new_findings = Vec::new();
        if spec.output.scan {
            for f in pii::scan(&window) {
                if f.end <= offset {
                    continue; // entirely in text already released
                }
                let action = spec.output.pii.action(f.kind);
                let start = f.start.max(offset) - offset;
                let end = f.end - offset;
                if action == Action::Block {
                    self.blocked = true;
                    let finding = FindingRecord {
                        kind: f.kind,
                        rule: f.rule,
                        action,
                        role: None,
                        text_index: 0,
                        start: self.released_bytes + start,
                        end: self.released_bytes + end,
                    };
                    self.findings.push(finding.clone());
                    self.pending.clear();
                    return Err(Blocked { finding });
                }
                new_findings.push((f, start, end, action));
                spans.push((start, end, Some((action, new_findings.len() - 1))));
            }
        }
        if spec.input.restore_in_response && !self.vault.is_empty() {
            for m in redact::PLACEHOLDER.find_iter(&self.pending) {
                spans.push((m.start(), m.end(), None));
            }
        }
        spans.sort_by_key(|s| s.0);

        let mut cut = if all {
            self.pending.len()
        } else {
            floor_boundary(&self.pending, self.pending.len().saturating_sub(self.holdback))
        };
        loop {
            let moved = spans.iter().find(|(s, e, _)| *s < cut && cut < *e).map(|(s, _, _)| *s);
            match moved {
                Some(s) => cut = s,
                None => break,
            }
        }
        if cut == 0 {
            return Ok(String::new());
        }

        let mut out = String::with_capacity(cut);
        let mut pos = 0;
        for (s, e, what) in spans.iter().filter(|(_, e, _)| *e <= cut) {
            let Some((action, idx)) = what else { continue };
            let (f, _, _, _) = &new_findings[*idx];
            if *s < pos {
                continue;
            }
            self.findings.push(FindingRecord {
                kind: f.kind,
                rule: f.rule,
                action: *action,
                role: None,
                text_index: 0,
                start: self.released_bytes + s,
                end: self.released_bytes + e,
            });
            if *action == Action::Mask {
                out.push_str(&self.pending[pos..*s]);
                out.push_str(&redact::mask(f.kind));
                pos = *e;
            }
        }
        out.push_str(&self.pending[pos..cut]);
        let out = if spec.input.restore_in_response { self.vault.restore(&out) } else { out };

        let released: String = self.pending.drain(..cut).collect();
        self.released_bytes += released.len();
        self.context.push_str(&released);
        if self.context.len() > self.holdback {
            let keep_from = floor_boundary(&self.context, self.context.len() - self.holdback);
            self.context.drain(..keep_from);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::detect::EntityKind;
    use crate::policy::PolicySet;
    use proptest::prelude::*;

    fn scanner(policy: &str, vault: Vault) -> StreamScanner {
        StreamScanner::new(PolicySet::example().policy(policy).unwrap(), Arc::new(vault), DEFAULT_HOLDBACK)
    }

    fn run(s: &mut StreamScanner, chunks: &[&str]) -> Result<String, Blocked> {
        let mut out = String::new();
        for c in chunks {
            out.push_str(&s.push(c)?);
        }
        out.push_str(&s.finish()?);
        Ok(out)
    }

    #[test]
    fn an_email_split_across_chunks_is_masked_whole() {
        let mut s = scanner("standard", Vault::new());
        let out = run(&mut s, &["Write to an", "a.sharma@exa", "mple.org for help."]).unwrap();
        assert_eq!(out, "Write to [REDACTED:EMAIL] for help.");
        assert_eq!(s.findings().len(), 1);
        assert_eq!(s.findings()[0].kind, EntityKind::Email);
    }

    #[test]
    fn a_secret_split_across_chunks_blocks_before_any_of_it_is_released() {
        let mut s = scanner("standard", Vault::new());
        let mut released = String::new();
        let key = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        let text = format!("Here is the key: {key} keep it safe");
        let mut blocked = None;
        for ch in text.as_bytes().chunks(3) {
            match s.push(std::str::from_utf8(ch).unwrap()) {
                Ok(t) => released.push_str(&t),
                Err(b) => {
                    blocked = Some(b);
                    break;
                }
            }
        }
        let b = blocked.expect("the key must block the stream");
        assert_eq!(b.finding.kind, EntityKind::Secret);
        assert!(!released.contains("AKIA"), "{released:?}");
        assert_eq!(s.finish().unwrap(), "", "nothing after a block");
    }

    #[test]
    fn context_before_the_window_still_counts() {
        // "password =" is released long before the value arrives.
        let mut s = StreamScanner::new(PolicySet::example().policy("standard").unwrap(), Arc::new(Vault::new()), 16);
        let mut out = String::new();
        out.push_str(&s.push("The config sets password = ").unwrap());
        out.push_str(&s.push(&" ".repeat(20)).unwrap());
        assert!(out.contains("password"), "the prefix was released: {out:?}");
        let r = s.push("'Tr0ub4dor&3x' and more text follows here");
        assert!(r.is_err(), "the assignment rule needs the released prefix: {out:?}");
    }

    #[test]
    fn placeholders_split_across_chunks_are_restored() {
        let mut v = Vault::new();
        let p = v.placeholder(EntityKind::Email, "ana@example.org");
        assert_eq!(p, "[EMAIL_1]");
        let mut s = scanner("standard", v);
        let out = run(&mut s, &["I wrote to [EMA", "IL_1] just now."]).unwrap();
        assert_eq!(out, "I wrote to ana@example.org just now.");
    }

    #[test]
    fn strict_policy_leaves_placeholders() {
        let mut v = Vault::new();
        v.placeholder(EntityKind::Email, "ana@example.org");
        let mut s = scanner("strict", v);
        assert_eq!(run(&mut s, &["to [EMAIL_1]"]).unwrap(), "to [EMAIL_1]");
    }

    #[test]
    fn text_is_held_back_until_it_is_safe() {
        let mut s = StreamScanner::new(PolicySet::example().policy("standard").unwrap(), Arc::new(Vault::new()), 20);
        assert_eq!(s.push("short").unwrap(), "");
        let r = s.push(" and then a much longer sentence arrives").unwrap();
        assert!(!r.is_empty() && s.pending_len() <= 20 + 4);
        let rest = s.finish().unwrap();
        assert_eq!(format!("{r}{rest}"), "short and then a much longer sentence arrives");
    }

    proptest! {
        #[test]
        fn chunking_never_changes_the_result(cut in 1usize..40) {
            let text = "Call +1 (415) 555-0100 or write ana@example.org; card 4111 1111 1111 1111 is not here, IP 10.0.0.7 is. Done.";
            let mut whole = scanner("strict", Vault::new());
            let expected = run(&mut whole, &[text]);
            let mut s = scanner("strict", Vault::new());
            let chunks: Vec<String> = text.as_bytes().chunks(cut).map(|c| String::from_utf8(c.to_vec()).unwrap()).collect();
            let refs: Vec<&str> = chunks.iter().map(String::as_str).collect();
            let got = run(&mut s, &refs);
            prop_assert_eq!(expected.is_err(), got.is_err());
            if let (Ok(e), Ok(g)) = (expected, got) {
                prop_assert_eq!(e, g);
            }
        }

        #[test]
        fn released_text_never_contains_a_maskable_value(cut in 1usize..12) {
            let text = "Reach me at very.long.address@example-company.org or 98765 43210 thanks";
            let mut s = scanner("standard", Vault::new());
            let chunks: Vec<String> = text.as_bytes().chunks(cut).map(|c| String::from_utf8(c.to_vec()).unwrap()).collect();
            let refs: Vec<&str> = chunks.iter().map(String::as_str).collect();
            let out = run(&mut s, &refs).unwrap();
            prop_assert!(!out.contains("@example"));
            prop_assert!(!out.contains("43210"));
            prop_assert_eq!(out, "Reach me at [REDACTED:EMAIL] or [REDACTED:PHONE] thanks");
        }
    }
}
