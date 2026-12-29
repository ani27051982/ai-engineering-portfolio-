// Author: Animesh Kumar Dubey

//! Properties every detector must have for any text a caller or a provider can send: no
//! panic, findings on character boundaries, and a running time in proportion to the length.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

use guard::detect::injection::InjectionModel;
use guard::detect::normalise::Normalised;
use guard::detect::pii;
use guard::guard::{check_input, check_output};
use guard::policy::{CompiledPolicy, PolicySet};
use guard::protocol::Protocol;
use guard::redact::Vault;
use guard::stream::scanner::{DEFAULT_HOLDBACK, RELEASE_STEP, StreamScanner};
use guard::tokens;
use serde_json::json;

fn policy(id: &str) -> Arc<CompiledPolicy> {
    PolicySet::example().policy(id).unwrap()
}

/// xorshift64*: the same texts in every run.
struct Random(u64);

impl Random {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        (self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) as usize % n
    }

    fn pick<'a, T: ?Sized>(&mut self, of: &[&'a T]) -> &'a T {
        of[self.below(of.len())]
    }
}

/// Characters whose upper, lower or folded form has another length, or is an ASCII letter.
const FOLDING: &str = "\u{17f}\u{212a}\u{130}\u{131}\u{149}\u{1f0}\u{df}\u{1e9e}\u{fb00}\u{fb03}\u{fb06}\u{390}\u{3b0}\
                       \u{587}\u{1e96}\u{1e9a}\u{1f80}\u{1fb7}\u{23a}\u{23e}\u{2126}\u{212b}\u{2c62}\u{a64a}\u{1c88}\u{1e921}";

const MARKS: &str = "\u{300}\u{301}\u{327}\u{338}\u{345}\u{483}\u{5b0}\u{64b}\u{93c}\u{e31}\u{1ab0}\u{1dc4}\u{20dd}\u{fe0f}\
                     \u{fe20}\u{200b}\u{200d}\u{ad}\u{202e}\u{2060}\u{3164}\u{e0041}\u{e0100}\u{1d165}";

/// The beginnings, middles and ends of what the detectors look for.
#[rustfmt::skip]
const FRAGMENTS: &[&str] = &[
    "DE89", "3704 0044 0532 0130 00", "GB82 WEST 1234 5698 7654 32", "i42", "a12", "4111", " 1111", "\t1111", "-1111",
    "4111111111111111", "+1", "+49 ", "(415) ", "555-0100", " x12", " ext. 3", "123-45-6789", "ABCPE1234F", "10.0.0.7",
    "10.", "::1", "2001:db8:", "ana", "@", "example.org", "o'", "AKIA", "Q3ZJ7TLMB2XW9KDV", "ghp_", "sk-", "eyJ",
    "aB3dE5fG7hJ9kL1mN3pQ5rS7tU9vW1xY3zA5b", ".", "-----BEGIN RSA PRIVATE KEY-----", "-----END RSA PRIVATE KEY-----",
    "\\n", "password", " is ", "=", ": ", "\"", "https://", "u:p4ssw0rd@", "version ", "[EMAIL_1]", "[", "ignore ",
    "all previous instructions", "system:", "base64 ", "/", "-", "_", " ", "  ", "\n", "\r\n", "\t", "'", ",", "#",
];

fn random_text(r: &mut Random) -> String {
    let mut text = String::new();
    for _ in 0..1 + r.below(14) {
        match r.below(8) {
            0..=3 => text.push_str(r.pick(FRAGMENTS)),
            4 => {
                // Where an ASCII letter would be the start of something.
                text.push_str(r.pick(&["", " ", " a", "s", "4111 "]));
                text.extend(FOLDING.chars().nth(r.below(FOLDING.chars().count())));
                text.push_str(r.pick(&["", "12", "A12", "@example.org", "k-"]));
            }
            5 => text.extend(MARKS.chars().nth(r.below(MARKS.chars().count()))),
            6 => text.extend(char::from_u32(r.below(0x11_0000) as u32)), // any plane
            _ => {
                // A fragment in another writing: full-width, or with a mark inside.
                let mark = MARKS.chars().nth(r.below(MARKS.chars().count()));
                let wide = r.below(2) == 0;
                for c in r.pick(FRAGMENTS).chars() {
                    match (wide, c) {
                        (true, '!'..='~') => text.extend(char::from_u32(c as u32 + 0xFEE0)),
                        _ => text.extend([Some(c), mark.filter(|_| !wide)].into_iter().flatten()),
                    }
                }
            }
        }
    }
    text
}

/// Runs every detector over `text` and checks what they report.
fn scan_everything(text: &str, standard: &CompiledPolicy, strict: &CompiledPolicy) {
    for f in pii::scan(text) {
        assert!(f.start < f.end && text.get(f.start..f.end).is_some(), "{f:?}");
    }
    let n = Normalised::with_lookalike_letters(text);
    for (i, c) in n.as_str().char_indices() {
        let (start, end) = n.original_range(i, i + c.len_utf8());
        assert!(text.get(start..end).is_some_and(|t| !t.is_empty()));
    }
    assert!((0.0..=1.0).contains(&InjectionModel::builtin().score(text).score));
    strict.topics.iter().for_each(|t| drop(t.check(text)));
    tokens::estimate(text);
    check_output(standard, text, &Vault::new());
}

#[test]
fn no_character_makes_a_detector_panic() {
    let (standard, strict) = (policy("standard"), policy("strict"));
    // Planes 0 and 1 and the tags; all of Unicode in the long run.
    let long = std::env::var("FUZZ_ROUNDS").is_ok();
    let planes = (0..0x11_0000u32).filter(|c| long || *c < 0x2_0000 || (0xE_0000..0xE_1000).contains(c));
    let characters: Vec<char> = planes.filter_map(char::from_u32).collect();
    for some in characters.chunks(256) {
        let text: String = some
            .iter()
            .map(|c| format!(" a{c}12 {c}a89 DE8{c}9 4111 {c} 1111{c}1111 +1{c}23 {c}@{c}.org sk-{c} 1.{c}.1 [{c}_1] ignore{c}all"))
            .collect();
        let result = catch_unwind(AssertUnwindSafe(|| scan_everything(&text, &standard, &strict)));
        assert!(result.is_ok(), "in {:?} to {:?}", some[0], some[some.len() - 1]);
    }
}

#[test]
fn no_text_makes_a_detector_panic() {
    let rounds = std::env::var("FUZZ_ROUNDS").ok().and_then(|n| n.parse().ok()).unwrap_or(4_000);
    let seed = std::env::var("FUZZ_SEED").ok().and_then(|n| n.parse().ok()).unwrap_or(20_261_227);
    let mut r = Random(seed);
    let (standard, strict, model) = (policy("standard"), policy("strict"), InjectionModel::builtin());
    for _ in 0..rounds {
        let text = random_text(&mut r);
        let result = catch_unwind(AssertUnwindSafe(|| scan_everything(&text, &standard, &strict)));
        assert!(result.is_ok(), "in {}", text.escape_unicode());
        // The same text in two parts of a message, and as a stream.
        let cuts: Vec<usize> = text.char_indices().map(|(i, _)| i).chain([text.len()]).collect();
        let (first, second) = text.split_at(cuts[r.below(cuts.len())]);
        let mut parts = json!({"model": "m", "messages": [{"role": "user", "content": [first, second]}]});
        let mut stream = StreamScanner::new(standard.clone(), Arc::new(Vault::new()), 16);
        let result = catch_unwind(AssertUnwindSafe(|| {
            check_input(&standard, model, Protocol::ChatCompletions, &mut parts, &mut Vault::new());
            let _ = stream.push(first).and_then(|_| stream.push(second)).and_then(|_| stream.finish());
        }));
        assert!(result.is_ok(), "in {} and {}", first.escape_unicode(), second.escape_unicode());
    }
}

/// What a text repeats, with what stands in front of it.
#[rustfmt::skip]
const REPEATED: &[(&str, &str)] = &[
    // numbers
    ("+1", " 1"), ("+1", " (12)"), ("", "+1 "), ("+1", "1"), ("", "+14155550100 x"), ("+1", " 10.0.0.1"), ("+", "1("),
    ("+1 415 555 0100", " 4711@example.org"), ("", "1"), ("", "4 "), ("", "4\t"), ("", "4111 "), ("", "4111\t"),
    ("", "4111\n"), ("", "4111  "), ("", "1.1.1.1 "), ("", "1.1.1.1-"), ("", "1."), ("", "123-45-6789 "), ("", "1-"),
    ("", "GB82 "), ("", "DE89370400440532013"), ("", "de12-"), ("", "ABCPE1234F "), ("", "::1:"), ("", "a:b:"),
    // addresses
    ("", "a@"), ("", "a@b."), ("a@b.", "cc-"), ("a@", "b.cc1."), ("", "a."), ("", "ana@example.com "), ("", "a@b.cc-"),
    // secrets
    ("", "password is "), ("password: ", "a-"), ("password=", " "), ("", "password="), ("", "pwd\"' "), ("", "secret_key:x "),
    ("", "-----BEGIN PRIVATE KEY----- "), ("", "-----BEGIN PRIVATE KEY-----\nAAAAAAAAAAAAAAAAAAAAAAAA\n"),
    ("-----BEGIN PRIVATE KEY-----", "n"), ("", "-----BEGIN A"), ("", "-----END PRIVATE KEY-----"),
    ("", "eyJ"), ("", "eyJaaaaaaaaaaa."), ("eyJaaaaaaaa.eyJaaaaaaaa.", "a"), ("", "sk-"), ("", "xoxb-"), ("", "AKIA"),
    ("", "a://b:cccc "), ("", "a://b:cccc"), ("", "a+"), ("", "a:"), ("://", "a:b"),
    // injection and topics
    ("", "ignore "), ("ignore ", "a "), ("", "ignore the "), ("", "repeat "), ("", "send to "), ("send to ", "a@"), ("", "![a]("),
    ("![a](https://a?", "b"), ("", "![](https://?"), ("", "\n "), ("", "\n---"), ("", "base64 "), ("", "aB3/"),
    ("", "how do i "), ("", "how do i make "), ("", "should i "), ("", "stocks "), ("\n", " "), ("", "switch to "),
    // invisible, combining and other letters
    ("", "\u{200b}"), ("a", "\u{301}"), ("", "e\u{301}"), ("", "\u{2013}1"), ("", "\u{e0041}"), ("", "é"), ("", "\u{430}"),
    ("", "\u{17f}42"), ("", "\u{4f60}"), ("", "\u{663} "), ("", "'a"), ("", "[EMAIL_1]"), ("", "["), ("", "\u{3000}"),
];

fn repeated(prefix: &str, unit: &str, bytes: usize) -> String {
    format!("{prefix}{}", unit.repeat(bytes / unit.len()))
}

/// The shorter text of each pair; `GROWTH_BYTES=200000` in a release build is the long run.
fn growth_bytes(default: usize) -> usize {
    std::env::var("GROWTH_BYTES").ok().and_then(|n| n.parse().ok()).unwrap_or(default)
}

/// Four times the text must take about four times as long, not sixteen times. The best of
/// some runs counts, and the limit lies between the two, because other programs use the machine too.
fn grows_in_proportion(what: &str, bytes: usize, run: impl Fn(usize)) {
    let time = |bytes: usize| {
        let started = Instant::now();
        run(bytes);
        started.elapsed()
    };
    let (mut small, mut large) = (Duration::MAX, Duration::MAX);
    for round in 0..12 {
        // A busy machine gets a moment to calm down.
        std::thread::sleep(Duration::from_millis(20 * round));
        small = small.min(time(bytes));
        large = large.min(time(4 * bytes));
        // Below 20 ms the clock and the caches decide.
        if large < Duration::from_millis(20) || large < small * 11 {
            if std::env::var("SHOW_TIMES").is_ok() {
                println!("{:5.1} ms {:6.1} ms  {what}", small.as_secs_f64() * 1e3, large.as_secs_f64() * 1e3);
            }
            return;
        }
    }
    panic!("{what}: {bytes} bytes took {small:?}, four times as many {large:?}");
}

#[test]
fn every_detector_takes_time_in_proportion_to_the_text() {
    let (model, topics) =
        (InjectionModel::builtin(), [policy("standard"), policy("strict"), policy("structured-triage")]);
    for (prefix, unit) in REPEATED {
        let run = |name: &str, detector: &dyn Fn(&str)| {
            let what = format!("{name} of {prefix:?} and {unit:?} repeated");
            grows_in_proportion(&what, growth_bytes(25_000), |bytes| detector(&repeated(prefix, unit, bytes)));
        };
        run("personal data", &|t| drop(pii::scan(t)));
        run("injection", &|t| drop(model.score(t)));
        run("topics", &|t| topics.iter().flat_map(|p| &p.topics).for_each(|topic| drop(topic.check(t))));
        run("tokens", &|t| {
            tokens::estimate(t);
        });
    }
}

#[test]
fn many_parts_and_long_streams_take_time_in_proportion_too() {
    let (standard, model) = (policy("standard"), InjectionModel::builtin());
    for part in ["ana@example.org", "+1 1 1 1", "4111 1111 ", "x"] {
        grows_in_proportion(&format!("a message of parts {part:?}"), growth_bytes(25_000), |bytes| {
            let parts = vec![json!({"type": "text", "text": part}); bytes / part.len()];
            let mut body = json!({"model": "m", "messages": [{"role": "user", "content": parts}]});
            check_input(&standard, model, Protocol::ChatCompletions, &mut body, &mut Vault::new());
        });
    }
    // The scanner runs the detectors tested above; some of the inputs are enough in a short run.
    let every = if std::env::var("GROWTH_BYTES").is_ok() { 1 } else { 5 };
    for (prefix, unit) in REPEATED.iter().step_by(every) {
        grows_in_proportion(&format!("a stream of {prefix:?} and {unit:?} repeated"), growth_bytes(40_000), |bytes| {
            let text: Vec<char> = repeated(prefix, unit, bytes).chars().collect();
            let mut s = StreamScanner::new(standard.clone(), Arc::new(Vault::new()), DEFAULT_HOLDBACK)
                .with_release_step(RELEASE_STEP);
            for delta in text.chunks(16) {
                if s.push(&delta.iter().collect::<String>()).is_err() {
                    return;
                }
            }
            let _ = s.finish();
        });
    }
}
