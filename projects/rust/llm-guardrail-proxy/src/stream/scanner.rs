// Author: Animesh Kumar Dubey

//! The output scanner for streamed replies: a sliding window that masks or blocks PII
//! and secrets before their bytes reach the caller, even when a value is split across
//! many chunks. A streamed reply gets the same decision as the same text in one piece.
//!
//! Incoming text is appended to a pending buffer. Only text that no later byte can change
//! the meaning of is released: at least `holdback` bytes behind the newest byte, and never
//! past the start of an unfinished candidate, that is, of text at the end of the buffer
//! that could still grow into a finding (the beginning of a token, an address, a number).
//! Such a candidate is held as long as it goes on, so a 900-byte token is held whole
//! although the hold-back is smaller. Findings that reach into the unfinished end wait for
//! the rest too. A value is therefore released whole, masked, or not at all.
//!
//! Detection runs over the end of the text already released plus the pending text, so
//! rules that need context before the value (`password = ...`) still fire; findings that
//! lie entirely in released text are ignored. A finding whose action is `block` stops the
//! stream, before any of it is released.

use std::sync::{Arc, LazyLock};

use regex::Regex;

use crate::detect::normalise::Normalised;
use crate::detect::{EntityKind, pii};
use crate::guard::FindingRecord;
use crate::policy::CompiledPolicy;
use crate::redact::{self, Action, Vault};

/// A span to rewrite: start, end, and the action with its finding index (None for a placeholder).
type Span = (usize, usize, Option<(Action, usize)>);

/// Default bytes held back at least. Values that may still grow are held beyond this, see
/// [`MAX_OPEN`].
pub const DEFAULT_HOLDBACK: usize = 128;

/// The window is scanned only when at least this many bytes beyond the hold-back are
/// waiting: nothing could be released earlier anyway, and scanning on every 3-byte
/// token would multiply the work. Text therefore reaches the caller in steps of about
/// this size, `holdback` bytes behind the provider.
pub const RELEASE_STEP: usize = 32;

/// Longest unfinished value held. Longer than any token or private key in use; if a value
/// still goes on after this many bytes the stream is stopped, because it can neither be
/// masked whole nor released.
pub const MAX_OPEN: usize = pii::PRIVATE_KEY_MAX + 1024;

/// Released text kept as context for the detectors: about this many bytes, more when that
/// would start inside a word or a row of numbers, but at most `MAX_CONTEXT`.
const CONTEXT: usize = 128;
const MAX_CONTEXT: usize = 512;

/// Longest run of white space kept in the context (`password =      ...`).
const MAX_CONTEXT_SPACES: usize = 24;

/// What the end of the text may still grow into: together with [`unfinished_word`] these
/// patterns match all beginnings of the detectors' patterns (and a little more). The match
/// that starts first decides. The tests cut many texts at every position to keep this in
/// step with [`crate::detect::pii`].
///
/// The first pattern has the values of bounded length and is matched on the last
/// `SHORT_TAIL` bytes only; the second has those that go on for any length.
static UNFINISHED_SHORT: LazyLock<Regex> = LazyLock::new(|| {
    let alternatives = [
        // numbers in groups (card, Aadhaar, SSN, phone, IPv4), a phone number's extension
        r"[+(0-9][0-9 .()\t\r\n-]{0,80}(?i:x|e(?:x(?:t(?:\.|e(?:n(?:s(?:i(?:on?)?)?)?)?)?)?)?)? ?[0-9]{0,6}",
        // IPv6
        r"[0-9a-fA-F:]{1,48}",
        // IBAN
        r"[A-Za-z]{2}[0-9]{2}(?:[ \t\r\n-]{0,2}[A-Za-z0-9]){0,30}[ \t\r\n-]{0,2}",
        // the first line of a private key
        r"-{1,5}|-----[A-Z ]{1,40}-{0,4}",
        // a placeholder
        r"\[[A-Z]{0,8}_?[0-9]{0,4}",
    ];
    Regex::new(&format!(r"(?:{})\z", alternatives.join("|"))).expect("unfinished pattern")
});
const SHORT_TAIL: usize = 128;
static UNFINISHED_LONG: LazyLock<Regex> = LazyLock::new(|| {
    let alternatives = [
        // tokens with a known beginning
        r"(?:eyJ|gh[pousr]_|github_pat_|sk-|xox[abposr]-|[rs]k_(?:live|test)_)[A-Za-z0-9_.-]*",
        // scheme://user:password@
        r"[A-Za-z][A-Za-z0-9+.-]*:(?:/|//[^\s:/@]*(?::[^\s:/@]*)?)?",
    ];
    Regex::new(&format!(r"(?:{})\z", alternatives.join("|"))).expect("unfinished pattern")
});

/// Where the word at the end starts, or the e-mail address when the domain is unfinished.
/// Longer words than an address may have before its `@` start later. (By hand, because
/// counted repeats of all Unicode letters make a slow pattern.)
fn unfinished_word(text: &str) -> usize {
    let back = |end: usize, most: usize, of: &str| {
        let run = text[..end].char_indices().rev().take(most);
        run.take_while(|(_, c)| c.is_alphanumeric() || of.contains(*c)).last().map_or(end, |(i, _)| i)
    };
    const LOCAL: &str = "._%+'-";
    let word = back(text.len(), 65, LOCAL);
    let domain = back(text.len(), usize::MAX, ".-");
    match text[..domain].strip_suffix('@') {
        Some(before) if back(before.len(), 65, LOCAL) < before.len() => word.min(back(before.len(), 65, LOCAL)),
        _ => word,
    }
}

/// The value after "password =" and the like, as far as it goes.
static UNFINISHED_VALUE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?i:key|secret|token|password|passwd|pwd)["']?\s*(?i:[:=]|is)\s*["']?([^\s"'`,;]+)\z"#)
        .expect("unfinished value pattern")
});

static KEY_LINE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"-----(BEGIN|END) (?:[A-Z]+ )?PRIVATE KEY-----").expect("private key line pattern"));

/// A JWT without its end.
static UNFINISHED_JWT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"eyJ[A-Za-z0-9_-]{8,}\.eyJ").expect("unfinished token pattern"));

/// Where the first candidate starts that a later character can still change; the length of
/// the text when there is none.
fn unfinished_from(text: &str) -> usize {
    let mut from = unfinished_word(text);
    let tail = floor_boundary(text, text.len().saturating_sub(SHORT_TAIL));
    if let Some(m) = UNFINISHED_SHORT.find(&text[tail..]) {
        from = from.min(tail + m.start());
    }
    if let Some(m) = UNFINISHED_LONG.find(text) {
        from = from.min(m.start());
    }
    if let Some(value) = UNFINISHED_VALUE.captures(text).and_then(|c| c.get(1)) {
        from = from.min(value.start());
    }
    if text.contains("PRIVATE KEY-----") {
        // The key that has begun and not ended.
        let mut begun = None;
        for line in KEY_LINE.captures_iter(text) {
            begun = if &line[1] == "END" { None } else { begun.or(line.get(0).map(|m| m.start())) };
        }
        from = from.min(begun.unwrap_or(from));
    }
    from
}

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
    next_scan: usize,
    signed: bool,
    withheld: bool,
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
            next_scan: 0,
            signed: false,
            withheld: false,
        }
    }

    /// Scans only once `step` bytes beyond the hold-back are waiting (see
    /// [`RELEASE_STEP`]); 0 scans on every push.
    pub fn with_release_step(mut self, step: usize) -> Self {
        self.step = step;
        self
    }

    /// For the text of a signed thinking block, which must not be edited: placeholders stay,
    /// and from the first finding to mask on nothing more is released.
    pub fn for_signed_text(mut self) -> Self {
        self.signed = true;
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
        if self.step > 0 && !self.blocked && self.pending.len() < self.next_scan.max(self.holdback + self.step) {
            return Ok(String::new());
        }
        let out = self.release(false);
        // A long value is not scanned again for every few bytes it grows.
        self.next_scan = self.pending.len() + self.step.max(self.pending.len() / 8);
        out
    }

    /// Ends the text: releases everything that is left.
    pub fn finish(&mut self) -> Result<String, Blocked> {
        self.release(true)
    }

    fn release(&mut self, all: bool) -> Result<String, Blocked> {
        if self.blocked {
            return Ok(String::new());
        }
        let policy = self.policy.clone();
        let spec = &policy.spec;
        let restore = spec.input.restore_in_response && !self.signed;
        let offset = self.context.len();
        let window = format!("{}{}", self.context, self.pending);
        // (start, end, action, kind index) in pending coordinates.
        let mut spans: Vec<Span> = Vec::new();
        let mut new_findings = Vec::new();
        let mut cut = if all {
            self.pending.len()
        } else {
            floor_boundary(&self.pending, self.pending.len().saturating_sub(self.holdback))
        };
        if spec.output.scan {
            let text = Normalised::new(&window);
            let mut open = if all { window.len() } else { text.original_start(unfinished_from(text.as_str())) };
            let too_long = window.len() - open > MAX_OPEN;
            if too_long && spec.output.pii.action(EntityKind::Secret) != Action::Allow {
                // The start of a JWT is only recognised with its third part.
                if let Some(m) = UNFINISHED_JWT.find(&window[open..]) {
                    let at = open + m.start();
                    return Err(self.stop(EntityKind::Secret, "jwt", at.max(offset) - offset, self.pending.len()));
                }
            }
            for f in pii::scan_normalised(&text) {
                if f.end <= offset {
                    continue; // entirely in text already released
                }
                let action = spec.output.pii.action(f.kind);
                let start = f.start.max(offset) - offset;
                let end = f.end - offset;
                let unfinished = f.end > open;
                // The first line of a private key is enough to stop.
                let certain = !unfinished || f.rule == "private_key";
                if (action == Action::Block && certain) || (action != Action::Allow && unfinished && too_long) {
                    return Err(self.stop(f.kind, f.rule, start, end));
                }
                if unfinished {
                    open = open.min(f.start);
                    continue;
                }
                new_findings.push((f, start, end, action));
                spans.push((start, end, Some((action, new_findings.len() - 1))));
            }
            if !too_long {
                cut = cut.min(open.max(offset) - offset);
            }
        }
        if restore && !self.vault.is_empty() {
            for m in redact::PLACEHOLDER.find_iter(&self.pending) {
                spans.push((m.start(), m.end(), None));
            }
        }
        spans.sort_by_key(|s| s.0);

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
                self.withheld |= self.signed;
                out.push_str(&self.pending[pos..*s]);
                out.push_str(&redact::mask(f.kind));
                pos = *e;
            }
        }
        out.push_str(&self.pending[pos..cut]);
        let out = if restore { self.vault.restore(&out) } else { out };

        let released: String = self.pending.drain(..cut).collect();
        self.released_bytes += released.len();
        self.keep_context(&released);
        Ok(if self.withheld { String::new() } else { out })
    }

    /// Records the finding (a range of the pending text) that stops the stream.
    fn stop(&mut self, kind: EntityKind, rule: &'static str, start: usize, end: usize) -> Blocked {
        let finding = FindingRecord {
            kind,
            rule,
            action: Action::Block,
            role: None,
            text_index: 0,
            start: self.released_bytes + start,
            end: self.released_bytes + end,
        };
        self.blocked = true;
        self.findings.push(finding.clone());
        self.pending.clear();
        Blocked { finding }
    }

    /// Adds released text to the context and drops what no detector looks back to.
    fn keep_context(&mut self, released: &str) {
        let mut spaces = self.context.chars().rev().take_while(|c| c.is_whitespace()).count();
        for c in released.chars() {
            spaces = if c.is_whitespace() { spaces + 1 } else { 0 };
            if spaces <= MAX_CONTEXT_SPACES {
                self.context.push(c);
            }
        }
        if self.context.len() <= CONTEXT {
            return;
        }
        let latest = floor_boundary(&self.context, self.context.len() - CONTEXT);
        let earliest = floor_boundary(&self.context, self.context.len().saturating_sub(MAX_CONTEXT));
        // Start after a space that does not separate two groups of digits.
        let from = self.context[earliest..latest]
            .rmatch_indices(char::is_whitespace)
            .map(|(i, m)| earliest + i + m.len())
            .find(|&i| {
                let digit_before = self.context[..i].trim_end().ends_with(|c: char| c.is_numeric());
                !(digit_before && self.context[i..].trim_start().starts_with(|c: char| c.is_numeric()))
            });
        self.context.drain(..from.unwrap_or(earliest));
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

    /// The decision for `text` in one piece and in chunks of `cut` characters.
    fn both(policy: &str, holdback: usize, text: &str, cut: usize) -> [(bool, String); 2] {
        let compiled = PolicySet::example().policy(policy).unwrap();
        let whole = crate::guard::check_output(&compiled, text, &Vault::new());
        let mut s = StreamScanner::new(compiled, Arc::new(Vault::new()), holdback).with_release_step(RELEASE_STEP);
        let mut out = String::new();
        let chars: Vec<char> = text.chars().collect();
        let mut blocked = false;
        for piece in chars.chunks(cut).map(|c| c.iter().collect::<String>()).map(Some).chain([None]) {
            let released = match piece {
                Some(p) => s.push(&p),
                None => s.finish(),
            };
            match released {
                Ok(t) => out.push_str(&t),
                Err(_) => {
                    blocked = true;
                    break;
                }
            }
        }
        [(whole.blocked, whole.text), (blocked, out)]
    }

    /// Texts with every kind of finding, near misses, and whatever a chunk could cut in two.
    fn corpus() -> Vec<String> {
        let mut texts: Vec<String> = crate::synth::pii_set(9, crate::synth::Split::Test, 6, 60)
            .into_iter()
            .map(|s| format!("Hello, here it is. {} That is all, thanks.", s.text))
            .collect();
        texts.extend(
            [
                "Call +1-415-555-0100X123 or +1-415-555-0100x123 or (415) 555-0100 ext. 12 or +1 415 555 0100 extra",
                "Your password is incorrect, please reset it. Password: required. The secret is patience and time.",
                "Room GB82 and room12 is free now and then, in 20 days we move to DE89 for good.",
                "It is 4111 1111 people, 0.5454545454545454 of all, on 2026-03-14 at 10:30:15. a::b and ::1 too.",
                "请联系ana@example.org，或者打电话给我们的办公室谢谢您的来信我们会尽快回复您的问题",
                "See https://example.org/a/b?c=d:e@f and sk-learn, task-force, risk- and eyJ; done",
                "[EMAIL_1] and [EMA and ----- and -----BEGIN and x: y",
                "row 7\t4111\t1111\t1111\t1111\t09/29\tand 4111\t1111\t1111\t1111\t1111\tdone",
                "ana\u{200b}@exam\u{ad}ple.org and 9\u{ff18}765\u{a0}43210 \u{2014} done",
            ]
            .map(str::to_string),
        );
        texts
    }

    #[test]
    fn a_stream_is_decided_like_the_same_text_in_one_piece() {
        for policy in ["standard", "strict"] {
            for text in corpus() {
                for (holdback, cut) in [(DEFAULT_HOLDBACK, 4), (16, 1), (16, 7), (64, 23)] {
                    let [(whole_blocked, whole), (blocked, out)] = both(policy, holdback, &text, cut);
                    assert_eq!(blocked, whole_blocked, "{policy} {holdback} {cut} {text:?}");
                    if !blocked {
                        assert_eq!(out, whole, "{policy} {holdback} {cut}");
                    }
                }
            }
        }
    }

    #[test]
    fn long_tokens_are_held_until_they_can_be_judged() {
        let run = |n: usize| "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5b".chars().cycle().take(n).collect::<String>();
        for (payload, signature) in [(200, 43), (257, 342), (900, 342)] {
            let text = format!("Here is the token: eyJ{}.eyJ{}.{} use it.", run(33), run(payload), run(signature));
            let mut s = scanner("standard", Vault::new()).with_release_step(RELEASE_STEP);
            let mut released = String::new();
            let mut stopped = false;
            let chunks = text.as_bytes().chunks(4).map(|c| std::str::from_utf8(c).unwrap());
            for c in chunks.map(Some).chain([None]) {
                let next = match c {
                    Some(c) => s.push(c),
                    None => s.finish(),
                };
                match next {
                    Ok(t) => released.push_str(&t),
                    Err(b) => {
                        assert_eq!((b.finding.rule, b.finding.start), ("jwt", 19));
                        stopped = true;
                        break;
                    }
                }
            }
            assert!(stopped, "{payload}: {} bytes released", released.len());
            assert!(!released.contains("eyJ"), "{released}");
        }
        let address = format!("{}@{}.example.org", run(60), vec![run(40); 4].join("."));
        let [_, (_, out)] = both("standard", DEFAULT_HOLDBACK, &format!("Write to {address} today"), 4);
        assert_eq!(out, "Write to [REDACTED:EMAIL] today");
    }

    fn masking_secrets() -> Arc<CompiledPolicy> {
        let mut p = PolicySet::example().policy("standard").unwrap().spec.clone();
        p.output.pii.actions.insert("secret".into(), Action::Mask);
        Arc::new(CompiledPolicy { spec: p, topics: vec![], schema: None })
    }

    #[test]
    fn a_private_key_is_masked_whole_when_the_policy_masks_secrets() {
        let line = "MIIEpAIBAAKCAQEAx9Zq3v".repeat(3);
        let head = format!("-----BEGIN {}-----", "PRIVATE KEY");
        let pem = format!("{head}\n{}\n{}", vec![line; 40].join("\n"), head.replace("BEGIN", "END"));
        let mut s = StreamScanner::new(masking_secrets(), Arc::new(Vault::new()), 128).with_release_step(32);
        let text = format!("The key:\n{pem}\nKeep it safe.");
        let chunks: Vec<&str> = text.as_bytes().chunks(5).map(|c| std::str::from_utf8(c).unwrap()).collect();
        assert_eq!(run(&mut s, &chunks).unwrap(), "The key:\n[REDACTED:SECRET]\nKeep it safe.");
    }

    #[test]
    fn a_value_without_end_stops_the_stream_and_plain_text_does_not() {
        for start in ["sk-", "eyJhbGciOiJIUzI1NiJ9.eyJ", "password="] {
            let mut s = StreamScanner::new(masking_secrets(), Arc::new(Vault::new()), 128).with_release_step(32);
            let mut released = s.push(&format!("Take this: {start}")).unwrap();
            let stopped = (0..4000).find_map(|_| match s.push("aB3dE5fG7h") {
                Ok(t) => {
                    released.push_str(&t);
                    None
                }
                Err(b) => Some(b),
            });
            assert_eq!(stopped.expect(start).finding.kind, EntityKind::Secret);
            assert!(!released.contains("aB3dE5"), "{start}: {released:?}");
        }
        // 60 kB without a space, and a row of numbers: released as it comes.
        for unit in ["{\"a\":[1,2],\"b\":\"c\"},", "字", "1234 "] {
            let mut s = scanner("standard", Vault::new()).with_release_step(RELEASE_STEP);
            let mut longest = 0;
            let mut out = String::new();
            for _ in 0..3000 {
                out.push_str(&s.push(unit).unwrap());
                longest = longest.max(s.pending_len());
            }
            out.push_str(&s.finish().unwrap());
            assert_eq!(out, unit.repeat(3000));
            assert!(longest < 600, "{unit}: {longest} bytes held");
        }
    }

    #[test]
    fn signed_text_is_released_unchanged_or_withheld() {
        let mut v = Vault::new();
        v.placeholder(EntityKind::Email, "ana@example.org");
        let mut s = scanner("standard", v.clone()).for_signed_text();
        assert_eq!(run(&mut s, &["about [EMA", "IL_1] only"]).unwrap(), "about [EMAIL_1] only");
        let mut s = scanner("standard", v).for_signed_text();
        let filler = "a word and another ".repeat(12);
        let out = run(&mut s, &[&filler, "then bo@example.net and more ", &filler]).unwrap();
        assert!(filler.starts_with(&out), "{out:?}");
        assert_eq!(s.findings().len(), 1);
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

    /// Values, beginnings of values, things that look like values, and glue.
    const FRAGMENTS: &[&str] = &[
        "ana@example.org",
        "o'brien@",
        "example.org",
        "+1 (415) 555-0100",
        " x12",
        "98765 43210",
        "4111 1111 1111 1111",
        "4111\u{a0}1111\u{a0}",
        "4111\t1111\t1111\t1111",
        "\t",
        "GB82 WEST 1234 5698 7654 32",
        "SW12 ",
        "10.0.0.7",
        "http://",
        "512-44-1234",
        "ABCPE1234F",
        "eyJhbGciOiJIUzI1NiJ9.",
        "eyJzdWIiOiIxMjM0NTY3ODkwIn0.",
        "c2lnbmF0dXJlLWhlcmU",
        "-----BEGIN PRIVATE KEY-----",
        "-----END PRIVATE KEY-----",
        "password",
        " is ",
        "incorrect",
        " = ",
        "Tr0ub4dor&3x",
        "\u{200b}",
        "４１",
        "word ",
        "1234 ",
        " ",
        "\n",
        "-",
        ".",
        ",",
        "/",
        ":",
        "\"",
        "a rather long sentence without anything to find in it, repeated to fill the window ",
    ];

    proptest! {
        #[test]
        fn random_texts_are_decided_like_the_same_text_in_one_piece(
            parts in proptest::collection::vec(proptest::sample::select(FRAGMENTS), 1..14),
            cut in 1usize..24,
        ) {
            let text = parts.concat();
            for policy in ["standard", "strict"] {
                let [whole, streamed] = both(policy, DEFAULT_HOLDBACK, &text, cut);
                prop_assert_eq!(whole.0, streamed.0, "{}: {:?}", policy, text);
                // The text of a blocked reply is not sent, so it is only compared otherwise.
                prop_assert!(whole.0 || whole.1 == streamed.1, "{}: {:?}: {:?} {:?}", policy, text, whole.1, streamed.1);
            }
        }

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
