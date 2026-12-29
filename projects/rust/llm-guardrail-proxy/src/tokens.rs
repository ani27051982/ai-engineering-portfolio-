// Author: Animesh Kumar Dubey

//! Approximate token counting for budgets and the `max_input_tokens` limit.
//!
//! Text is split the way byte-pair-encoding tokenizers of the GPT family pre-tokenize
//! (contractions, a word with its leading space, digit runs of up to three, punctuation
//! runs, whitespace), and each piece is charged by shape: a short ASCII word is one
//! token, a long word one token per four to five letters, non-Latin text about one token
//! per character, punctuation about one token per two characters. The result is an
//! estimate, not a tokenizer: it is used to reserve budget before the call and to
//! refuse oversized prompts; the provider's reported usage settles the budget after the
//! call when it is available. The tests pin the behaviour; see README "Limitations".

use std::sync::LazyLock;

use regex::Regex;

static PIECES: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"'(?:[sdmt]|ll|ve|re)|[^\r\n\p{L}\p{N}]?\p{L}+|\p{N}{1,3}| ?[^\s\p{L}\p{N}]+[\r\n]*|\s*[\r\n]+|\s+")
        .expect("pre-tokenizer pattern")
});

fn piece_cost(piece: &str) -> usize {
    let letters: Vec<char> = piece.chars().filter(|c| c.is_alphabetic()).collect();
    if !letters.is_empty() {
        let ascii = letters.iter().filter(|c| c.is_ascii()).count();
        let other = letters.len() - ascii;
        // Scripts without spaces (CJK) and most non-Latin scripts cost about a token per
        // character; accented Latin letters inside words about half that.
        let non_ascii_cost = letters
            .iter()
            .filter(|c| !c.is_ascii())
            .map(|&c| if (c as u32) < 0x0250 { 0.5 } else { 1.0 })
            .sum::<f64>()
            .ceil() as usize;
        let ascii_cost = match ascii {
            0 => 0,
            1..=6 => 1,
            n => 1 + (n - 6).div_ceil(4),
        };
        let lead = usize::from(piece.starts_with(|c: char| !c.is_alphabetic() && c != ' ' && c != '\''));
        return (ascii_cost + non_ascii_cost).max(usize::from(other == 0)) + lead;
    }
    if piece.chars().all(char::is_numeric) {
        return 1;
    }
    // Tokenizers have tokens for short runs of white space only; a long run costs several.
    let breaks = piece.chars().filter(|c| matches!(c, '\r' | '\n')).count();
    if piece.chars().all(char::is_whitespace) {
        return (breaks.div_ceil(4) + (piece.chars().count() - breaks) / 16).max(1);
    }
    let punct = piece.chars().filter(|c| !c.is_whitespace()).count();
    punct.div_ceil(2).max(1) + breaks / 4
}

/// Estimated tokens of `text`.
pub fn estimate(text: &str) -> usize {
    PIECES.find_iter(text).map(|m| piece_cost(m.as_str())).sum()
}

/// Estimated tokens of a chat request: the texts plus a small per-message overhead
/// for role markers (four tokens per message and three for the reply primer, as chat
/// formats commonly add).
pub fn estimate_messages<'a>(texts: impl IntoIterator<Item = &'a str>, messages: usize) -> usize {
    texts.into_iter().map(estimate).sum::<usize>() + messages * 4 + 3
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn short_words_are_one_token_each() {
        assert_eq!(estimate(""), 0);
        assert_eq!(estimate("hello"), 1);
        assert_eq!(estimate("Hello world"), 2);
        assert_eq!(estimate("the cat sat on the mat"), 6);
    }

    #[test]
    fn long_words_numbers_and_punctuation() {
        assert_eq!(estimate("internationalization"), 1 + 14usize.div_ceil(4));
        assert_eq!(estimate("1234567"), 3, "digits go in runs of three");
        assert_eq!(estimate("!!!!"), 2);
        assert_eq!(estimate("don't"), 2);
    }

    #[test]
    fn non_latin_scripts_cost_about_a_token_per_character() {
        assert_eq!(estimate("你好世界"), 4);
        assert!(estimate("नमस्ते दुनिया") >= 6);
        assert_eq!(estimate("café"), 2);
    }

    #[test]
    fn english_prose_is_near_four_characters_per_token() {
        let text = "The proxy estimates tokens before the call so that a tenant's daily budget can be \
                    reserved atomically, and settles the reservation with the provider's reported usage \
                    afterwards. Oversized prompts are refused before any bytes leave the network.";
        let ratio = text.len() as f64 / estimate(text) as f64;
        assert!((3.5..=5.5).contains(&ratio), "{ratio}");
    }

    #[test]
    fn long_white_space_is_not_free() {
        assert_eq!(estimate("a \n\n b"), 3);
        for unit in [" ", "\n", " \n", "\u{a0}"] {
            assert!(estimate(&format!("a.{}b", unit.repeat(100_000))) > 1000, "{unit:?}");
        }
    }

    #[test]
    fn messages_add_framing_overhead() {
        assert_eq!(estimate_messages(["hi", "there"], 2), 2 + 8 + 3);
    }

    proptest! {
        #[test]
        fn concatenation_is_roughly_additive(a in "[a-zA-Z ,.]{0,60}", b in "[a-zA-Z ,.]{0,60}") {
            let joined = estimate(&format!("{a} {b}"));
            prop_assert!(joined <= estimate(&a) + estimate(&b) + 2);
            prop_assert!(joined + 2 >= estimate(&a).max(estimate(&b)));
        }

        #[test]
        fn never_more_than_one_token_per_byte_plus_one(s in "\\PC{0,200}") {
            prop_assert!(estimate(&s) <= s.len() + 1);
        }
    }
}
