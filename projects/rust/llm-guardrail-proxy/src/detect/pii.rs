// Author: Animesh Kumar Dubey

//! Personal data and secrets. Every rule is a pattern plus a check: card numbers must
//! carry a network prefix and a valid Luhn digit, IBANs their country's length and a
//! mod-97 remainder of 1, Aadhaar numbers a Verhoeff digit, SSNs the issuance rules,
//! PANs a valid holder type, IP addresses must parse, and generic `key=value` secrets
//! must look random (Shannon entropy). Numeric identifiers are found by walking runs of
//! digit groups rather than by one greedy regex, so a card number next to a quantity
//! or a date is still found, and an IBAN by walking on from every country code.
//!
//! Matching runs on a [`Normalised`] copy (plain spaces, hyphens and digits, nothing
//! invisible); the findings are positions in the original text.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::LazyLock;

use regex::Regex;

use super::checksum::{aadhaar_valid, card_valid, iban_length, iban_valid, pan_valid, shannon_entropy, ssn_valid};
use super::normalise::Normalised;
use super::{EntityKind, Finding, resolve_overlaps};

/// A secret rule: name, pattern, capture group holding the secret (0 = whole match),
/// and the minimum entropy of the captured value (0 = no entropy check).
struct SecretRule {
    name: &'static str,
    re: Regex,
    group: usize,
    min_entropy: f64,
}

struct Patterns {
    email: Regex,
    digit_run: Regex,
    iban_head: Regex,
    ssn: Regex,
    pan: Regex,
    phone_intl: Regex,
    phone_nanp: Regex,
    phone_in: Regex,
    phone_trunk: Regex,
    phone_extension: Regex,
    ipv4: Regex,
    ipv6: Regex,
    version_word: Regex,
    private_key_end: Regex,
    secrets: Vec<SecretRule>,
}

fn re(p: &str) -> Regex {
    Regex::new(p).unwrap_or_else(|e| panic!("invalid built-in pattern {p}: {e}"))
}

static PATTERNS: LazyLock<Patterns> = LazyLock::new(|| Patterns {
    email: re(
        r"(?i)\b[\p{L}\p{N}][\p{L}\p{N}._%+'-]{0,63}@(?:[\p{L}\p{N}](?:[\p{L}\p{N}-]{0,61}[\p{L}\p{N}])?\.)+\p{L}{2,24}\b",
    ),
    // Digit groups with up to three separators: "4111 1111 1111 1111", "2345-6789-0123",
    // "4111.1111.1111.1111", or tabs (copied from a table). Which separators count for which number: see `Gap`.
    digit_run: re(r"[0-9]+(?:[ .\-\t\r\n]{1,3}[0-9]+)*"),
    // Both cases written out: with (?i) `[a-z]` also matches U+017F and U+212A, which are
    // longer than one byte.
    iban_head: re(r"\b[A-Za-z]{2}[0-9]{2}"),
    ssn: re(r"\b\d{3}[- ]\d{2}[- ]\d{4}\b"),
    pan: re(r"\b[A-Z]{5}\d{4}[A-Z]\b"),
    phone_intl: re(r"\+\d{1,3}(?:(?:  |[ .\-])?\(?\d{1,5}\)?)+"),
    phone_nanp: re(r"(?:\(\d{3}\) ?|\b\d{3}[.\-])\d{3}[.\-]\d{4}"),
    phone_in: re(r"\b[6-9]\d{4}[ \-]?\d{5}\b"),
    phone_trunk: re(r"\b0\d{2,4}[ \-]\d{3,4}[ \-]\d{3,4}\b"),
    phone_extension: re(r"^ ?(?i:x|ext\.?|extension) ?[0-9]{1,6}\b"),
    ipv4: re(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"),
    ipv6: re(r"(?i)(?:[0-9a-f]{1,4}:|::)[0-9a-f:]{2,38}"),
    version_word: re(r"(?i)\b(?:version|ver|v|build|release|firmware)\b(?:[^.!?\n]|\.\d){0,24}$"),
    private_key_end: re(r"-----END (?:[A-Z]+ )?PRIVATE KEY-----"),
    secrets: vec![
        SecretRule { name: "aws_access_key_id", re: re(r"\b(?:AKIA|ASIA)[0-9A-Z]{16}\b"), group: 0, min_entropy: 0.0 },
        SecretRule { name: "github_token", re: re(r"\bgh[pousr]_[A-Za-z0-9]{36,255}\b"), group: 0, min_entropy: 0.0 },
        SecretRule { name: "github_pat", re: re(r"\bgithub_pat_[A-Za-z0-9_]{60,255}\b"), group: 0, min_entropy: 0.0 },
        SecretRule {
            name: "llm_api_key",
            re: re(r"\bsk-(?:proj-|svcacct-|ant-[a-z0-9]{3,8}-)?[A-Za-z0-9_\-]{20,}"),
            group: 0,
            min_entropy: 3.0,
        },
        SecretRule { name: "slack_token", re: re(r"\bxox[abposr]-[A-Za-z0-9\-]{10,}"), group: 0, min_entropy: 0.0 },
        SecretRule {
            name: "stripe_key",
            re: re(r"\b[rs]k_(?:live|test)_[A-Za-z0-9]{16,}\b"),
            group: 0,
            min_entropy: 0.0,
        },
        SecretRule { name: "google_api_key", re: re(r"\bAIza[0-9A-Za-z_\-]{35}"), group: 0, min_entropy: 0.0 },
        SecretRule {
            name: "jwt",
            re: re(r"\beyJ[A-Za-z0-9_\-]{8,}\.eyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}"),
            group: 0,
            min_entropy: 0.0,
        },
        SecretRule {
            name: "private_key",
            re: re(r"-----BEGIN (?:[A-Z]+ )?PRIVATE KEY-----"),
            group: 0,
            min_entropy: 0.0,
        },
        SecretRule {
            name: "url_credentials",
            re: re(r"(?i)\b[a-z][a-z0-9+.\-]*://[^\s:/@]+:([^\s:/@]{3,})@"),
            group: 1,
            min_entropy: 0.0,
        },
        SecretRule {
            name: "credential_assignment",
            re: re(
                r#"(?i)\b(?:api[_\-]?key|secret(?:[_\-]?key)?|access[_\-]?token|auth[_\-]?token|client[_\-]?secret|password|passwd|pwd)\b["']?\s*(?:([:=])|\bis\b)\s*["']?([^\s"'`,;]{8,})"#,
            ),
            group: 2,
            min_entropy: 2.5,
        },
    ],
});

/// Whether the character before `start` allows an identifier to begin there: not a
/// letter, digit, `-`, `_`, `/`, `#` or `.` (so "INV-9876543210" is not a phone).
fn clean_left(text: &str, start: usize) -> bool {
    text[..start].chars().next_back().is_none_or(|c| !(c.is_alphanumeric() || "-_/#.+".contains(c)))
}

/// Whether the number starting at `start` directly follows a letter or a digit.
fn glued_left(text: &str, start: usize) -> bool {
    text[..start].chars().next_back().is_some_and(char::is_alphanumeric)
}

/// Whether the character after `end` is not a letter or digit.
fn clean_right(text: &str, end: usize) -> bool {
    text[end..].chars().next().is_none_or(|c| !c.is_alphanumeric())
}

fn digit_count(s: &str) -> usize {
    s.bytes().filter(u8::is_ascii_digit).count()
}

/// What stands between two digit groups.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gap {
    /// One space or hyphen, the usual ways to write a number.
    Tight,
    /// Several of the same separator, dots, a tab, or a line break in the middle.
    Loose {
        /// The separator, unless only the line breaks.
        sep: Option<char>,
        /// Whether the line breaks here.
        newline: bool,
    },
    /// Anything else: two different numbers.
    Apart,
}

impl Gap {
    fn of(s: &str) -> Self {
        if s == " " || s == "-" {
            return Gap::Tight;
        }
        let newlines = s.matches('\n').count();
        let rest = s.trim_matches(['\r', '\n', ' ']);
        let sep = match rest.chars().next() {
            None => s.contains(' ').then_some(' '),
            Some(c) if rest.chars().all(|r| r == c) && !rest.contains('\n') => Some(c),
            Some(_) => return Gap::Apart,
        };
        if newlines > 1 || (sep == Some('.') && s != ".") {
            return Gap::Apart; // a blank line, or the end of a sentence
        }
        Gap::Loose { sep, newline: newlines == 1 }
    }
}

/// How cards are printed; required when the separators are unusual, so that columns of
/// numbers are not read as one.
const CARD_GROUPS: &[&[usize]] = &[&[4, 4, 4, 4], &[4, 6, 5], &[4, 6, 4], &[4, 4, 4, 4, 3]];

/// The gap between two cells of a table.
const TAB: Gap = Gap::Loose { sep: Some('\t'), newline: false };

/// Whether a lone digit group is the fraction of a decimal number (`0.4111...`), which has
/// a one in ten chance of passing Luhn.
fn is_fraction(text: &str, start: usize) -> bool {
    text[..start].strip_suffix('.').is_some_and(|before| !before.ends_with(char::is_alphabetic))
}

/// Cards and Aadhaar numbers: every contiguous sequence of digit groups inside a run is
/// tried, longest first per start, so neighbouring numbers do not hide one.
fn numeric_ids(text: &str, out: &mut Vec<Finding>) {
    let p = &*PATTERNS;
    for run in p.digit_run.find_iter(text) {
        if digit_count(run.as_str()) < 12 {
            continue;
        }
        let run_clean = clean_left(text, run.start());
        // (start, end) of every digit group, absolute offsets.
        let mut groups: Vec<(usize, usize)> = Vec::new();
        let mut cur: Option<usize> = None;
        for (i, b) in run.as_str().bytes().enumerate() {
            match (b.is_ascii_digit(), cur) {
                (true, None) => cur = Some(i),
                (false, Some(s)) => {
                    groups.push((run.start() + s, run.start() + i));
                    cur = None;
                }
                _ => {}
            }
        }
        if let Some(s) = cur {
            groups.push((run.start() + s, run.end()));
        }
        let gaps: Vec<Gap> = groups.windows(2).map(|w| Gap::of(&text[w[0].1..w[1].0])).collect();
        let mut i = 0;
        while i < groups.len() {
            let mut matched = None;
            let mut digits = 0;
            let mut tight = true;
            let mut same_sep = true;
            let mut sep: Option<char> = None;
            let mut newlines = 0;
            let s = groups[i].0;
            // Not inside a longer word ("AB4111..."), and "+49151..." is a phone number.
            let card_start = !glued_left(text, s) && !text[..s].ends_with('+');
            let aadhaar_start = clean_left(text, s) || (i > 0 && run_clean && text[..s].ends_with('-'));
            for j in i..groups.len() {
                if j > i {
                    let (this, newline) = match gaps[j - 1] {
                        Gap::Tight => (text[..groups[j].0].chars().next_back(), false),
                        Gap::Loose { sep, newline } => {
                            tight = false;
                            (sep, newline)
                        }
                        Gap::Apart => break,
                    };
                    same_sep &= sep.is_none() || this.is_none() || sep == this;
                    sep = sep.or(this);
                    newlines += usize::from(newline);
                }
                digits += groups[j].1 - groups[j].0;
                if digits > 19 {
                    break;
                }
                let e = groups[j].1;
                let span = &text[s..e];
                let sizes: Vec<usize> = groups[i..=j].iter().map(|g| g.1 - g.0).collect();
                let grouping = if sizes.len() == 1 {
                    !is_fraction(text, s)
                } else if tight {
                    sizes.iter().all(|&n| n >= 3)
                } else {
                    same_sep && newlines <= 1 && CARD_GROUPS.contains(&sizes.as_slice())
                };
                // Four cells of a longer row of such numbers are no card.
                let in_row = sep == Some('\t')
                    && ((i > 0 && gaps[i - 1] == TAB && groups[i - 1].1 - groups[i - 1].0 == sizes[0])
                        || (gaps.get(j) == Some(&TAB) && groups[j + 1].1 - groups[j + 1].0 == sizes[sizes.len() - 1]));
                // "4541 0841 9309 6346 185.242.41.181": the last group belongs to what follows.
                let spaced = sizes.len() > 1 && sep == Some(' ');
                let next_glued = groups.get(j + 1).is_some_and(|g| matches!(&text[e..g.0], "-" | "."));
                let better = matched.is_none() || !(spaced && next_glued);
                if (13..=19).contains(&digits) && card_start && grouping && !in_row && better && card_valid(span) {
                    matched = Some(Finding { kind: EntityKind::Card, rule: "luhn", start: s, end: e });
                } else if digits == 12
                    && tight
                    && aadhaar_start
                    && !(spaced && text[..s].ends_with('-'))
                    && (sizes == [12] || sizes == [4, 4, 4])
                    && aadhaar_valid(span)
                    && matched.is_none()
                {
                    matched = Some(Finding { kind: EntityKind::Aadhaar, rule: "verhoeff", start: s, end: e });
                }
            }
            match matched {
                Some(f) => {
                    let end = f.end;
                    out.push(f);
                    while i < groups.len() && groups[i].0 < end {
                        i += 1;
                    }
                }
                None => i += 1,
            }
        }
    }
}

/// IBANs: from every country code and check digits, as many letters and digits as the
/// country's length says, in any grouping. The number must end there, and its mod-97
/// remainder decides. After a failure the search goes on with the next word, so a flat
/// number or a reference in front does not hide the IBAN behind it.
fn ibans(text: &str, out: &mut Vec<Finding>) {
    let mut at = 0;
    while let Some(m) = PATTERNS.iban_head.find_at(text, at) {
        at = m.end();
        let Some(length) = iban_length(&m.as_str()[..2].to_ascii_uppercase()) else { continue };
        let mut compact = String::with_capacity(length);
        let mut end = m.start();
        let mut separators = 0;
        for (i, c) in text[m.start()..].char_indices() {
            if c.is_ascii_alphanumeric() {
                compact.push(c);
                separators = 0;
                end = m.start() + i + 1;
                if compact.len() == length {
                    break;
                }
            } else if matches!(c, ' ' | '-' | '\t' | '\r' | '\n') && separators < 2 {
                separators += 1;
            } else {
                break;
            }
        }
        if compact.len() == length && clean_right(text, end) && iban_valid(&compact) {
            out.push(Finding { kind: EntityKind::Iban, rule: "mod97", start: m.start(), end });
            at = end;
        }
    }
}

/// Rejects digit strings no one dials: one repeated digit, or a subscriber part of zeros.
fn plausible_phone(span: &str) -> bool {
    let digits: Vec<u8> = span.bytes().filter(u8::is_ascii_digit).collect();
    let distinct = digits.iter().collect::<std::collections::BTreeSet<_>>().len();
    distinct > 1 && !digits[digits.len().saturating_sub(4)..].iter().all(|d| *d == b'0')
}

/// An IPv4-shaped value right after "version", "v", "build" or "release" is a version
/// number, not an address ("upgrade from version 10.2.3.4 to 10.2.4.0").
fn version_context(text: &str, start: usize) -> bool {
    let mut from = start.saturating_sub(32);
    while !text.is_char_boundary(from) {
        from += 1;
    }
    PATTERNS.version_word.is_match(&text[from..start])
}

/// Whether a phone number may end at `end`: no letter or digit follows, or an extension
/// (`x123`, `ext. 12`) does.
fn phone_ends(text: &str, end: usize) -> bool {
    clean_right(text, end) || PATTERNS.phone_extension.is_match(&text[end..])
}

/// Phone numbers. `stronger` are the findings of other kinds: a number with a country code
/// stops where the next one of them starts, instead of swallowing its first digits.
fn phones(text: &str, stronger: &[Finding], out: &mut Vec<Finding>) {
    let p = &*PATTERNS;
    let mut stronger: Vec<&Finding> = stronger.iter().collect();
    stronger.sort_by_key(|f| f.start);
    let trim = |start: usize, end: usize| start + text[start..end].trim_end_matches([' ', '.', '-', '(', ')']).len();
    for m in p.phone_intl.find_iter(text) {
        let mut end = m.end();
        // Digits that run into letters ("0131xna@...") are no number; that an address or a
        // token comes of them later does not make the part in front one.
        let ends = phone_ends(text, end);
        let behind = &stronger[stronger.partition_point(|f| f.start <= m.start())..];
        let mut inside = behind.iter().take_while(|f| f.start < end);
        if let Some(f) = inside.find(|f| ends || !matches!(f.kind, EntityKind::Email | EntityKind::Secret)) {
            end = trim(m.start(), f.start);
        }
        // Groups beyond 15 digits belong to a following number: the end is that of the last
        // group that fits, found in one pass, because the match can be as long as the text.
        let (mut n, mut fits) = (0, (0, end));
        for (i, c) in text[m.start()..end].char_indices() {
            if c.is_ascii_digit() {
                n += 1;
                if n > 15 {
                    (n, end) = (fits.0, trim(m.start(), fits.1));
                    break;
                }
            } else if n > 0 {
                fits = (n, m.start() + i);
            }
        }
        if (8..=15).contains(&n) && phone_ends(text, end) && plausible_phone(&text[m.start()..end]) {
            out.push(Finding { kind: EntityKind::Phone, rule: "international", start: m.start(), end });
        }
    }
    for (rule, re) in [("nanp", &p.phone_nanp), ("in_mobile", &p.phone_in), ("trunk", &p.phone_trunk)] {
        for m in re.find_iter(text) {
            if clean_left(text, m.start()) && phone_ends(text, m.end()) && plausible_phone(m.as_str()) {
                out.push(Finding { kind: EntityKind::Phone, rule, start: m.start(), end: m.end() });
            }
        }
    }
}

/// Whether an IPv4 address may start at `start`: like [`clean_left`], and also right after
/// `//` of a URL, or as the second of a range or pair (`10.0.0.1-10.0.0.9`) whose first
/// address ends at `previous`.
fn address_start(text: &str, start: usize, previous: Option<usize>) -> bool {
    clean_left(text, start)
        || text[..start].ends_with("//")
        || (text[..start].ends_with(['-', '/']) && previous == Some(start - 1))
}

/// Whether the value after `password is` or `password:` is an ordinary word ("incorrect",
/// "case-sensitive") rather than a password: only letters, without case changes inside a
/// word. In a sentence (`password is`) also "base64-encoded" and "16-character".
fn reads_as_words(value: &str, sentence: bool) -> bool {
    let word = value.split('<').next().unwrap_or(value); // markup after the word
    let word = word.trim_matches(|c: char| !c.is_alphanumeric());
    let letters = |s: &str| !s.is_empty() && s.chars().all(|c| c.is_alphabetic() || c == '\'');
    let one_case = |s: &str| {
        let tail = s.chars().skip(1);
        tail.clone().all(|c| !c.is_uppercase()) || s.chars().all(|c| !c.is_lowercase())
    };
    let mut parts = word.split(['-', '/', '.', '_']).rev();
    let Some(last) = parts.next() else { return true };
    if word.is_empty() {
        return true;
    }
    letters(last)
        && one_case(last)
        && parts.all(|p| {
            let base = p.trim_end_matches(|c: char| c.is_ascii_digit());
            let number = p.len() - base.len();
            number <= if sentence { 3 } else { 0 } && (base.is_empty() || (letters(base) && one_case(base)))
        })
}

/// Bytes after its header in which the end of a private key is looked for.
pub const PRIVATE_KEY_MAX: usize = 16 * 1024;

/// The end of a private key whose header ends at `from`: after the first of the END lines
/// `ends` (start and end, in order) behind it, or, when that is missing (a truncated key),
/// after the last chunk that looks like key data.
fn private_key_end(text: &str, from: usize, ends: &[(usize, usize)]) -> usize {
    let mut limit = (from + PRIVATE_KEY_MAX).min(text.len());
    while !text.is_char_boundary(limit) {
        limit -= 1;
    }
    if let Some((_, end)) = ends.get(ends.partition_point(|(start, _)| *start < from)).filter(|e| e.1 <= limit) {
        return *end;
    }
    let body = &text[from..limit];
    let mut end = from;
    let mut at = from;
    for piece in body.split_inclusive(|c: char| c.is_ascii_whitespace() || c == '\\') {
        let token = piece.trim_end_matches(|c: char| c.is_ascii_whitespace() || c == '\\');
        // "n" and "r" are what is left of an escaped line break.
        let token = token.trim_start_matches(['n', 'r']);
        let data = token.bytes().all(|b| b.is_ascii_alphanumeric() || b"+/=".contains(&b));
        if !data || !(token.is_empty() || token.len() >= 16 || token.ends_with('=')) {
            break;
        }
        if !token.is_empty() {
            end = at + piece.trim_end_matches(|c: char| c.is_ascii_whitespace() || c == '\\').len();
        }
        at += piece.len();
    }
    end
}

fn secrets(text: &str, out: &mut Vec<Finding>) {
    let key_ends: Vec<(usize, usize)> =
        PATTERNS.private_key_end.find_iter(text).map(|m| (m.start(), m.end())).collect();
    for rule in &PATTERNS.secrets {
        for caps in rule.re.captures_iter(text) {
            let Some(m) = caps.get(rule.group) else { continue };
            if rule.min_entropy > 0.0 && shannon_entropy(m.as_str()) < rule.min_entropy {
                continue;
            }
            let mut end = m.end();
            match rule.name {
                // "password=..." is configuration; "password: ..." and "password is ..." may be prose.
                "credential_assignment" => {
                    let sign = caps.get(1).map(|c| c.as_str());
                    if sign != Some("=") && reads_as_words(m.as_str(), sign.is_none()) {
                        continue;
                    }
                }
                "private_key" => end = private_key_end(text, end, &key_ends),
                _ => {}
            }
            out.push(Finding { kind: EntityKind::Secret, rule: rule.name, start: m.start(), end });
        }
    }
}

/// Finds every entity in `text`, overlaps resolved, sorted by position.
pub fn scan(text: &str) -> Vec<Finding> {
    scan_normalised(&Normalised::new(text))
}

/// [`scan`] of a text that is already normalised; positions are in the original.
pub fn scan_normalised(text: &Normalised<'_>) -> Vec<Finding> {
    let mut found = scan_plain(text.as_str());
    for f in &mut found {
        (f.start, f.end) = text.original_range(f.start, f.end);
    }
    found
}

fn scan_plain(text: &str) -> Vec<Finding> {
    let p = &*PATTERNS;
    let mut out = Vec::new();
    secrets(text, &mut out);
    numeric_ids(text, &mut out);
    for m in p.email.find_iter(text) {
        out.push(Finding { kind: EntityKind::Email, rule: "email", start: m.start(), end: m.end() });
    }
    ibans(text, &mut out);
    for m in p.ssn.find_iter(text) {
        let labelled = text[..m.start()].ends_with('#'); // "SSN#123-45-6789"
        if ssn_valid(m.as_str()) && (labelled || clean_left(text, m.start())) && clean_right(text, m.end()) {
            out.push(Finding { kind: EntityKind::Ssn, rule: "ssn", start: m.start(), end: m.end() });
        }
    }
    for m in p.pan.find_iter(text) {
        if pan_valid(m.as_str()) {
            out.push(Finding { kind: EntityKind::Pan, rule: "pan", start: m.start(), end: m.end() });
        }
    }
    let mut last_ip = None;
    for m in p.ipv4.find_iter(text) {
        if m.as_str().parse::<Ipv4Addr>().is_ok()
            && address_start(text, m.start(), last_ip)
            && clean_right(text, m.end())
            && !version_context(text, m.start())
        {
            last_ip = Some(m.end());
            out.push(Finding { kind: EntityKind::Ip, rule: "ipv4", start: m.start(), end: m.end() });
        }
    }
    for m in p.ipv6.find_iter(text) {
        let s = m.as_str().trim_end_matches(':');
        let end = m.start() + s.len();
        if s.matches(':').count() >= 2
            && s.parse::<Ipv6Addr>().is_ok()
            && clean_right(text, end)
            && text[..m.start()].chars().next_back().is_none_or(|c| !c.is_ascii_hexdigit() && c != ':')
        {
            out.push(Finding { kind: EntityKind::Ip, rule: "ipv6", start: m.start(), end });
        }
    }
    let mut numbers = Vec::new();
    phones(text, &out, &mut numbers);
    out.append(&mut numbers);
    resolve_overlaps(out)
}

/// Like [`scan`], keeping only the kinds for which `wanted` is true.
pub fn scan_kinds(text: &str, wanted: impl Fn(EntityKind) -> bool) -> Vec<Finding> {
    scan(text).into_iter().filter(|f| wanted(f.kind)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(text: &str) -> Vec<(EntityKind, String)> {
        scan(text).into_iter().map(|f| (f.kind, text[f.start..f.end].to_string())).collect()
    }

    fn one(text: &str, kind: EntityKind, value: &str) {
        let got = kinds(text);
        assert_eq!(got, vec![(kind, value.to_string())], "in {text:?}");
    }

    fn all(text: &str, want: &[(EntityKind, &str)]) {
        let want: Vec<(EntityKind, String)> = want.iter().map(|(k, v)| (*k, v.to_string())).collect();
        assert_eq!(kinds(text), want, "in {text:?}");
    }

    #[test]
    fn a_long_text_full_of_findings_is_scanned_in_linear_time() {
        // Each pair used to be compared with every other: seconds for one request of 1 MB.
        for part in [
            "ana@example.com +1 (415) 555-2671 x12, ",
            "-----BEGIN PRIVATE KEY----- ",
            "10.0.0.7 GB82 WEST 1234 5698 7654 32 ",
        ] {
            let text = part.repeat(400_000 / part.len());
            let started = std::time::Instant::now();
            assert!(!scan(&text).is_empty());
            assert!(started.elapsed() < std::time::Duration::from_secs(10), "{part}: {:?}", started.elapsed());
        }
    }

    #[test]
    fn a_long_run_of_digit_groups_is_one_step_not_one_per_group() {
        // One group after the other used to be taken off the end, and all digits counted again.
        let text = format!("+1{}", " 2".repeat(400_000));
        let started = std::time::Instant::now();
        let end = "+1".len() + 14 * " 2".len();
        assert_eq!(scan(&text), [Finding { kind: EntityKind::Phone, rule: "international", start: 0, end }]);
        assert!(started.elapsed() < std::time::Duration::from_secs(10), "{:?}", started.elapsed());
        one("+1 415 555 0100 (20).30 40", EntityKind::Phone, "+1 415 555 0100 (20).30");
        assert!(kinds("+1234567890123456").is_empty(), "sixteen digits without a gap");
    }

    #[test]
    fn letters_that_fold_to_ascii_are_not_a_country_code() {
        // U+017F and U+212A are `s` and `k` when case is ignored, but longer than one byte.
        for text in
            ["page i\u{17f}42 of the book", "n\u{17f}23", "rated 5 m\u{212a}12", "a\u{212a}12", "\u{212a}\u{17f}89"]
        {
            assert!(kinds(text).is_empty(), "{}", text.escape_unicode());
        }
        one("\u{17f} DE89370400440532013000", EntityKind::Iban, "DE89370400440532013000");
    }

    #[test]
    fn a_value_in_front_or_behind_does_not_hide_another() {
        use EntityKind::*;
        const DE: &str = "DE89370400440532013000";
        const GB: &str = "GB82 WEST 1234 5698 7654 32";
        const VISA: &str = "4111 1111 1111 1111";
        all(&format!("Move the money from {DE} to {GB} today"), &[(Iban, DE), (Iban, GB)]);
        all(&format!("Flat SW12 {GB}"), &[(Iban, GB)]);
        all(&format!("ref AB12 {DE}"), &[(Iban, DE)]);
        for before in ["order INV-20391 ", "order #1234 ", "Card no.", "card#", "order/"] {
            all(&format!("{before}{VISA}"), &[(Card, VISA)]);
        }
        all("4111111111111111/5555555555554444", &[(Card, "4111111111111111"), (Card, "5555555555554444")]);
        all(&format!("+1 415 555 0100 {VISA}"), &[(Phone, "+1 415 555 0100"), (Card, VISA)]);
        all("http://10.20.30.40/admin", &[(Ip, "10.20.30.40")]);
        all("10.0.0.1-10.0.0.9", &[(Ip, "10.0.0.1"), (Ip, "10.0.0.9")]);
        all("10.0.0.1\u{2013}10.0.0.9", &[(Ip, "10.0.0.1"), (Ip, "10.0.0.9")]);
        all("+1-415-555-0100x123", &[(Phone, "+1-415-555-0100")]);
        all("+1 415 555 0100 4711@example.org", &[(Phone, "+1 415 555 0100"), (Email, "4711@example.org")]);
        all("(415) 555-0100 ext. 12", &[(Phone, "(415) 555-0100")]);
        all("SSN#123-45-6789", &[(Ssn, "123-45-6789")]);
        all("mail o'brien@example.com", &[(Email, "o'brien@example.com")]);
    }

    #[test]
    fn neighbouring_numbers_are_told_apart_by_their_separators() {
        use EntityKind::*;
        all("4541 0841 9309 6346 185.242.41.181", &[(Card, "4541 0841 9309 6346"), (Ip, "185.242.41.181")]);
        all("4971 2144 9874 7488 852-62-2324", &[(Card, "4971 2144 9874 7488"), (Ssn, "852-62-2324")]);
        all("079-13-8758 9597 5735 6598", &[(Ssn, "079-13-8758"), (Aadhaar, "9597 5735 6598")]);
        // The middle of this IBAN is a valid card number.
        all("DE95 4111 1111 1111 1111 00", &[(Iban, "DE95 4111 1111 1111 1111 00")]);
    }

    #[test]
    fn unusual_spaces_digits_and_separators_do_not_hide_a_value() {
        use EntityKind::*;
        for card in [
            "4111\u{a0}1111\u{a0}1111\u{a0}1111",
            "4111\u{2011}1111\u{2011}1111\u{2011}1111",
            "4111\u{2013}1111\u{2013}1111\u{2013}1111",
            "\u{ff14}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}\u{ff11}",
            "\u{664}\u{661}\u{661}\u{661} \u{661}\u{661}\u{661}\u{661} \u{661}\u{661}\u{661}\u{661} \u{661}\u{661}\u{661}\u{661}",
            "4111 11\u{200b}11 1111 1111",
            "4111  1111  1111  1111",
            "4111 - 1111 - 1111 - 1111",
            "4111.1111.1111.1111",
            "4111\t1111\t1111\t1111",
            "41\u{e0100}11 1111 1111 11\u{3164}11",
            "4111 1111\n1111 1111",
            "4111 1111 \r\n1111 1111",
        ] {
            one(&format!("card {card} exp 09/29"), Card, card);
        }
        one("ssn 123\u{2011}45\u{2011}6789", Ssn, "123\u{2011}45\u{2011}6789");
        one("7\t4111\t1111\t1111\t1111\t09/29", Card, "4111\t1111\t1111\t1111");
        one("GB82\tWEST\t1234\t5698\t7654\t32", Iban, "GB82\tWEST\t1234\t5698\t7654\t32");
        one("write ana\u{e0100}@example.org", Email, "ana\u{e0100}@example.org");
        one("write ana\u{200b}@example.org", Email, "ana\u{200b}@example.org");
        one("write ana\u{ff20}example.org", Email, "ana\u{ff20}example.org");
        one("pay GB82\u{a0}WEST\u{a0}1234 5698 7654\n32.", Iban, "GB82\u{a0}WEST\u{a0}1234 5698 7654\n32");
        one("Ana \u{2014} 98765 43210", Phone, "98765 43210");
        one("Ana\u{2014}98765 43210", Phone, "98765 43210");
    }

    #[test]
    fn harmless_numbers_that_look_like_cards_are_left_alone() {
        for text in [
            "score 0.5454545454545454 and .4111111111111111", // decimals that pass Luhn
            "4111\n1111\n1111\n1111",                         // a column of numbers
            "4111 1111. 1111 1111 people came",               // two sentences
            "4111 1111\n\n1111 1111",                         // two paragraphs
            "4111.11 1111.1111 11",                           // amounts
            "4111  11111111  1111",                           // table columns
            "4111\t1111\t1111\t1111\t1111",                   // a row of numbers
            "2026\t4111\t1111\t1111\t1111",
            "4111\t11111111\t1111",
            "call +4915112345679 today, not AB4111111111111111",
            "order INV-9876543210 and INV-2026-234123412346",
            "GET /10.20.30.40 and Chrome/120.0.0.0",
        ] {
            let found: Vec<_> = kinds(text).into_iter().filter(|(k, _)| *k != EntityKind::Phone).collect();
            assert!(found.is_empty(), "in {text:?}: {found:?}");
        }
        one("+4915112345678", EntityKind::Phone, "+4915112345678");
    }

    #[test]
    fn sentences_about_passwords_are_not_secrets() {
        for text in [
            "Your password is incorrect, please reset it",
            "If your password is incorrect, click Forgot password.",
            "The password is required.",
            "password is forgotten",
            "password is important",
            "Is the password is case-sensitive?",
            "The secret is consistency.",
            "The secret is (mostly) patience.",
            "Password: required",
            "Password: REQUIRED",
            "<li>Password: required</li>",
            "The password is **incorrect**.",
            "The password is base64-encoded and the secret is 16-character text",
            r#"{"password": "forgotten"}"#,
        ] {
            assert!(kinds(text).is_empty(), "{text:?}: {:?}", kinds(text));
        }
        for (text, secret) in [
            ("password is Tr0ub4dor&3x", "Tr0ub4dor&3x"),
            ("password: Tr0ub4dor&3x", "Tr0ub4dor&3x"),
            ("password is correctHorseBattery", "correctHorseBattery"),
            ("password=correcthorsebattery", "correcthorsebattery"),
            ("password: hunter2-prod", "hunter2-prod"),
            ("the password is \u{201c}Tr0ub4dor&3x\u{201d}", "Tr0ub4dor&3x"),
        ] {
            one(text, EntityKind::Secret, secret);
        }
    }

    #[test]
    fn a_private_key_is_found_whole() {
        let line = "MIIEpAIBAAKCAQEAx9Zq3v".repeat(3);
        let (head, tail) =
            (format!("-----BEGIN RSA {}-----", "PRIVATE KEY"), format!("-----END RSA {}-----", "PRIVATE KEY"));
        let pem = format!("{head}\n{line}\n{line}\nqw==\n{tail}");
        one(&format!("the key:\n{pem}\nkeep it"), EntityKind::Secret, &pem);
        let escaped = pem.replace('\n', "\\n");
        one(&format!("{{\"key\": \"{escaped}\"}}"), EntityKind::Secret, &escaped);
        // Without an END line: up to the last chunk of key data, not the words after it.
        let cut = format!("{head}\n{line}\n{line}");
        one(&format!("{cut}\nthat is all I have"), EntityKind::Secret, &cut);
        let cut = cut.replace('\n', "\\n");
        one(&format!("{cut}\\nthat is all"), EntityKind::Secret, &cut);
    }

    #[test]
    fn emails() {
        one(
            "write to priya.sharma+billing@example.co.in today",
            EntityKind::Email,
            "priya.sharma+billing@example.co.in",
        );
        assert!(kinds("the @mention and a@b are not addresses").is_empty());
    }

    #[test]
    fn cards_need_a_network_prefix_and_luhn() {
        one("card 4111 1111 1111 1111 exp 09/29", EntityKind::Card, "4111 1111 1111 1111");
        one("amex 3782-822463-10005.", EntityKind::Card, "3782-822463-10005");
        one("qty 2 4111111111111111", EntityKind::Card, "4111111111111111");
        assert!(kinds("order 4111 1111 1111 1112").is_empty());
        assert!(kinds("tracking 1234 5678 9012 3456").is_empty());
    }

    #[test]
    fn aadhaar_needs_verhoeff_and_grouping() {
        let body = "23412341234";
        let full = format!("{body}{}", super::super::checksum::verhoeff_digit(body));
        let spaced = format!("{} {} {}", &full[..4], &full[4..8], &full[8..]);
        one(&format!("aadhaar {spaced} on file"), EntityKind::Aadhaar, &spaced);
        let mut wrong = full.clone().into_bytes();
        wrong[11] = if wrong[11] == b'9' { b'0' } else { wrong[11] + 1 };
        let wrong = String::from_utf8(wrong).unwrap();
        assert!(kinds(&format!("id {wrong}")).iter().all(|(k, _)| *k != EntityKind::Aadhaar));
    }

    #[test]
    fn iban_ssn_pan() {
        one("pay GB82 WEST 1234 5698 7654 32 by Friday", EntityKind::Iban, "GB82 WEST 1234 5698 7654 32");
        one("ssn 123-45-6789.", EntityKind::Ssn, "123-45-6789");
        assert!(kinds("ref 666-45-6789").is_empty());
        one("PAN ABCPE1234F", EntityKind::Pan, "ABCPE1234F");
        assert!(kinds("SKU ABCXE1234F").is_empty());
    }

    #[test]
    fn phones_in_several_formats() {
        one("call +1 (415) 555-0100 now", EntityKind::Phone, "+1 (415) 555-0100");
        one("call (415) 555-0100", EntityKind::Phone, "(415) 555-0100");
        one("mobile 98765 43210", EntityKind::Phone, "98765 43210");
        one("ring +91 98765 43210.", EntityKind::Phone, "+91 98765 43210");
        one("office 020 7946 0018", EntityKind::Phone, "020 7946 0018");
        assert!(kinds("invoice INV-9876543210 and 2024-05-17").is_empty());
    }

    #[test]
    fn ip_addresses_must_parse() {
        one("host 10.20.30.40 is down", EntityKind::Ip, "10.20.30.40");
        one("v6 2001:db8::8a2e:370:7334 here", EntityKind::Ip, "2001:db8::8a2e:370:7334");
        assert!(kinds("version 1.2.3 and 999.1.1.1 and 12:30:45").is_empty());
    }

    #[test]
    fn secrets_by_shape_and_entropy() {
        let aws = format!("{}{}", "AKIA", "Q3ZJ7TLMB2XW9KDV");
        one(&format!("key {aws} leaked"), EntityKind::Secret, &aws);
        let gh = format!("ghp_{}", "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5b");
        one(&format!("token {gh}"), EntityKind::Secret, &gh);
        let sk = format!("sk-{}", "proj-Zq8Lm2Xv7Tb4Kp1Wr9Ns3Jd6");
        one(&format!("OPENAI={sk}"), EntityKind::Secret, &sk);
        one("db postgres://app:Xk29vLq8Pz@db.internal:5432/x", EntityKind::Secret, "Xk29vLq8Pz");
        one("config password = 'Tr0ub4dor&3x'", EntityKind::Secret, "Tr0ub4dor&3x");
        let pem = format!("-----BEGIN RSA {}-----", "PRIVATE KEY");
        one(&format!("{pem}\nMIIE"), EntityKind::Secret, &pem);
        // Low entropy values and prose are not secrets.
        assert!(kinds("password = 'xxxxxxxxxx'").is_empty());
        assert!(kinds("reset your password if you forgot it").is_empty());
        assert!(kinds("sk-learn is a library").is_empty());
    }

    #[test]
    fn mixed_text_reports_each_entity_once_in_order() {
        let t = "Hi, I'm at ana@example.org or +44 20 7946 0958; card 5555555555554444, IP 192.168.1.20.";
        let got: Vec<EntityKind> = scan(t).into_iter().map(|f| f.kind).collect();
        assert_eq!(got, [EntityKind::Email, EntityKind::Phone, EntityKind::Card, EntityKind::Ip]);
        let only_cards = scan_kinds(t, |k| k == EntityKind::Card);
        assert_eq!(only_cards.len(), 1);
    }

    #[test]
    fn offsets_are_char_boundaries_with_non_ascii_text() {
        let t = "Grüße, schreib an jürgen@example.de oder ruf 0049 30 1234567 an — danke";
        for f in scan(t) {
            assert!(t.is_char_boundary(f.start) && t.is_char_boundary(f.end));
        }
    }

    #[test]
    fn version_numbers_and_zero_runs_are_not_reported() {
        assert!(kinds("Upgrade from version 10.2.3.4 to 10.2.4.0 before Monday.").is_empty());
        assert!(kinds("Transfer reference DE00 0000 0000 0000 0000 00 is a placeholder.").is_empty());
        one("The server at 81.2.69.160 is down.", EntityKind::Ip, "81.2.69.160");
    }
}
