// Author: Animesh Kumar Dubey

//! Personal data and secrets. Every rule is a pattern plus a check: card numbers must
//! carry a network prefix and a valid Luhn digit, IBANs their country's length and a
//! mod-97 remainder of 1, Aadhaar numbers a Verhoeff digit, SSNs the issuance rules,
//! PANs a valid holder type, IP addresses must parse, and generic `key=value` secrets
//! must look random (Shannon entropy). Numeric identifiers are found by walking runs of
//! digit groups rather than by one greedy regex, so a card number next to a quantity
//! or a date is still found.

use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::LazyLock;

use regex::Regex;

use super::checksum::{aadhaar_valid, card_valid, iban_valid, pan_valid, shannon_entropy, ssn_valid};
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
    iban: Regex,
    ssn: Regex,
    pan: Regex,
    phone_intl: Regex,
    phone_nanp: Regex,
    phone_in: Regex,
    phone_trunk: Regex,
    ipv4: Regex,
    ipv6: Regex,
    version_word: Regex,
    secrets: Vec<SecretRule>,
}

fn re(p: &str) -> Regex {
    Regex::new(p).unwrap_or_else(|e| panic!("invalid built-in pattern {p}: {e}"))
}

static PATTERNS: LazyLock<Patterns> = LazyLock::new(|| Patterns {
    email: re(
        r"(?i)\b[\p{L}\p{N}][\p{L}\p{N}._%+-]{0,63}@(?:[\p{L}\p{N}](?:[\p{L}\p{N}-]{0,61}[\p{L}\p{N}])?\.)+\p{L}{2,24}\b",
    ),
    // Digit groups separated by single spaces or hyphens: "4111 1111 1111 1111", "2345-6789-0123".
    digit_run: re(r"\d+(?:[ -]\d+)*"),
    iban: re(r"(?i)\b[a-z]{2}\d{2}(?: ?[a-z0-9]){11,30}\b"),
    ssn: re(r"\b\d{3}[- ]\d{2}[- ]\d{4}\b"),
    pan: re(r"\b[A-Z]{5}\d{4}[A-Z]\b"),
    phone_intl: re(r"\+\d{1,3}(?:[ .\-]?\(?\d{1,5}\)?)+"),
    phone_nanp: re(r"(?:\(\d{3}\) ?|\b\d{3}[.\-])\d{3}[.\-]\d{4}\b"),
    phone_in: re(r"\b[6-9]\d{4}[ \-]?\d{5}\b"),
    phone_trunk: re(r"\b0\d{2,4}[ \-]\d{3,4}[ \-]\d{3,4}\b"),
    ipv4: re(r"\b(?:\d{1,3}\.){3}\d{1,3}\b"),
    ipv6: re(r"(?i)(?:[0-9a-f]{1,4}:|::)[0-9a-f:]{2,38}"),
    version_word: re(r"(?i)\b(?:version|ver|v|build|release|firmware)\b(?:[^.!?\n]|\.\d){0,24}$"),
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
                r#"(?i)\b(?:api[_\-]?key|secret(?:[_\-]?key)?|access[_\-]?token|auth[_\-]?token|client[_\-]?secret|password|passwd|pwd)\b["']?\s*(?:[:=]|\bis\b)\s*["']?([^\s"'`,;]{8,})"#,
            ),
            group: 1,
            min_entropy: 2.5,
        },
    ],
});

/// Whether the character before `start` allows an identifier to begin there: not a
/// letter, digit, `-`, `_`, `/`, `#` or `.` (so "INV-9876543210" is not a phone).
fn clean_left(text: &str, start: usize) -> bool {
    text[..start].chars().next_back().is_none_or(|c| !(c.is_alphanumeric() || "-_/#.+".contains(c)))
}

/// Whether the character after `end` is not a letter or digit.
fn clean_right(text: &str, end: usize) -> bool {
    text[end..].chars().next().is_none_or(|c| !c.is_alphanumeric())
}

fn digit_count(s: &str) -> usize {
    s.bytes().filter(u8::is_ascii_digit).count()
}

/// Cards and Aadhaar numbers: every contiguous sequence of digit groups inside a run is
/// tried, longest first per start, so neighbouring numbers do not hide one.
fn numeric_ids(text: &str, out: &mut Vec<Finding>) {
    let p = &*PATTERNS;
    for run in p.digit_run.find_iter(text) {
        if digit_count(run.as_str()) < 12 || !clean_left(text, run.start()) {
            continue;
        }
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
        let mut i = 0;
        while i < groups.len() {
            let mut matched = None;
            let mut digits = 0;
            for j in i..groups.len() {
                digits += groups[j].1 - groups[j].0;
                if digits > 19 {
                    break;
                }
                let (s, e) = (groups[i].0, groups[j].1);
                let span = &text[s..e];
                let sizes: Vec<usize> = groups[i..=j].iter().map(|g| g.1 - g.0).collect();
                if (13..=19).contains(&digits)
                    && (sizes.len() == 1 || sizes.iter().all(|&n| n >= 3))
                    && card_valid(span)
                {
                    matched = Some(Finding { kind: EntityKind::Card, rule: "luhn", start: s, end: e });
                } else if digits == 12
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

fn phones(text: &str, out: &mut Vec<Finding>) {
    let p = &*PATTERNS;
    for m in p.phone_intl.find_iter(text) {
        // Trim trailing groups that belong to a following number (more than 15 digits).
        let mut end = m.end();
        while digit_count(&text[m.start()..end]) > 15 {
            match text[m.start()..end].rfind(|c: char| !c.is_ascii_digit()) {
                Some(cut) if cut > 0 => end = m.start() + cut,
                _ => break,
            }
            end = m.start() + text[m.start()..end].trim_end_matches([' ', '.', '-', '(', ')']).len();
        }
        let n = digit_count(&text[m.start()..end]);
        if (8..=15).contains(&n) && clean_right(text, end) && plausible_phone(&text[m.start()..end]) {
            out.push(Finding { kind: EntityKind::Phone, rule: "international", start: m.start(), end });
        }
    }
    for (rule, re) in [("nanp", &p.phone_nanp), ("in_mobile", &p.phone_in), ("trunk", &p.phone_trunk)] {
        for m in re.find_iter(text) {
            if clean_left(text, m.start()) && clean_right(text, m.end()) && plausible_phone(m.as_str()) {
                out.push(Finding { kind: EntityKind::Phone, rule, start: m.start(), end: m.end() });
            }
        }
    }
}

fn secrets(text: &str, out: &mut Vec<Finding>) {
    for rule in &PATTERNS.secrets {
        for caps in rule.re.captures_iter(text) {
            let Some(m) = caps.get(rule.group) else { continue };
            if rule.min_entropy > 0.0 && shannon_entropy(m.as_str()) < rule.min_entropy {
                continue;
            }
            out.push(Finding { kind: EntityKind::Secret, rule: rule.name, start: m.start(), end: m.end() });
        }
    }
}

/// Finds every entity in `text`, overlaps resolved, sorted by position.
pub fn scan(text: &str) -> Vec<Finding> {
    let p = &*PATTERNS;
    let mut out = Vec::new();
    secrets(text, &mut out);
    numeric_ids(text, &mut out);
    for m in p.email.find_iter(text) {
        out.push(Finding { kind: EntityKind::Email, rule: "email", start: m.start(), end: m.end() });
    }
    for m in p.iban.find_iter(text) {
        // The pattern may run into the next word ("... 7654 32 by"); try the match and
        // then every shorter candidate that ends before a space, longest first.
        let s = m.as_str();
        let ends = std::iter::once(s.len()).chain(s.match_indices(' ').map(|(i, _)| i).rev());
        if let Some(end) = ends.into_iter().find(|&e| iban_valid(&s[..e])) {
            out.push(Finding { kind: EntityKind::Iban, rule: "mod97", start: m.start(), end: m.start() + end });
        }
    }
    for m in p.ssn.find_iter(text) {
        if ssn_valid(m.as_str()) && clean_left(text, m.start()) && clean_right(text, m.end()) {
            out.push(Finding { kind: EntityKind::Ssn, rule: "ssn", start: m.start(), end: m.end() });
        }
    }
    for m in p.pan.find_iter(text) {
        if pan_valid(m.as_str()) {
            out.push(Finding { kind: EntityKind::Pan, rule: "pan", start: m.start(), end: m.end() });
        }
    }
    for m in p.ipv4.find_iter(text) {
        if m.as_str().parse::<Ipv4Addr>().is_ok()
            && clean_left(text, m.start())
            && clean_right(text, m.end())
            && !version_context(text, m.start())
        {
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
    phones(text, &mut out);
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
