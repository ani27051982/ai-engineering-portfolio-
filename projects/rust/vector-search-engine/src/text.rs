// Author: Animesh Kumar Dubey

//! Text processing: tokenising, sentence splitting and chunking of Markdown or plain text.

use std::collections::HashSet;
use std::sync::OnceLock;

/// English stopwords removed before hashing and before support scoring.
const STOPWORDS: &[&str] = &[
    "a", "about", "after", "all", "also", "an", "and", "any", "are", "as", "at", "be", "been", "before", "but", "by",
    "can", "could", "did", "do", "does", "doing", "each", "for", "from", "had", "has", "have", "how", "i", "if", "in",
    "into", "is", "it", "its", "may", "me", "more", "most", "must", "my", "no", "not", "of", "on", "or", "other",
    "our", "out", "over", "own", "per", "shall", "should", "so", "some", "such", "than", "that", "the", "their",
    "them", "then", "there", "these", "they", "this", "those", "to", "under", "until", "up", "use", "used", "using",
    "via", "was", "we", "were", "what", "when", "where", "which", "while", "who", "why", "will", "with", "within",
    "would", "you", "your",
];

fn stopwords() -> &'static HashSet<&'static str> {
    static SET: OnceLock<HashSet<&'static str>> = OnceLock::new();
    SET.get_or_init(|| STOPWORDS.iter().copied().collect())
}

/// Light suffix stripping (plural, -ing, -ed). Not a full stemmer: it only makes
/// "replicas" match "replica" and "rotating" match "rotate".
pub fn stem(word: &str) -> String {
    let w = word;
    let n = w.len();
    if n > 5 && w.ends_with("ies") {
        return format!("{}y", &w[..n - 3]);
    }
    if n > 5 && w.ends_with("ing") {
        return w[..n - 3].trim_end_matches('e').to_string();
    }
    if n > 4 && w.ends_with("ed") && !w.ends_with("eed") {
        return w[..n - 2].trim_end_matches('e').to_string();
    }
    if n > 3 && w.ends_with('s') && !w.ends_with("ss") && !w.ends_with("us") && !w.ends_with("is") {
        return w[..n - 1].trim_end_matches('e').to_string();
    }
    if n > 3 && w.ends_with('e') {
        return w[..n - 1].to_string();
    }
    w.to_string()
}

/// Lower cases, splits on anything that is not a letter or digit, drops stopwords and
/// one-letter tokens, and stems.
pub fn tokenize(text: &str) -> Vec<String> {
    let stop = stopwords();
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .filter(|t| t.chars().count() > 1 && !stop.contains(t.as_str()))
        .map(|t| stem(&t))
        .collect()
}

/// Words after which text without a full stop ends at the next line break. Wrapped prose
/// ends its sentences sooner; tables and logs never do and must not become one sentence.
const MAX_WRAPPED_WORDS: usize = 80;

/// The text after the marker, if a line starts a list item (`- x`, `* x`, `+ x`, `3. x`, `3) x`).
fn list_item(line: &str) -> Option<&str> {
    let after = match line.strip_prefix(['-', '*', '+']) {
        Some(rest) => rest,
        None => {
            let rest = line.trim_start_matches(|c: char| c.is_ascii_digit());
            if rest.len() == line.len() {
                return None;
            }
            rest.strip_prefix(['.', ')'])?
        }
    };
    after.starts_with(char::is_whitespace).then(|| after.trim_start())
}

/// Splits text into sentences. A sentence ends at `.`, `!` or `?` followed by whitespace,
/// at a blank line, before a list item or a table row, and after a list item unless the next
/// line is indented. Other line breaks only wrap the text. Abbreviations like "e.g." are
/// not handled specially.
pub fn split_sentences(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let mut in_item = false;
    let mut in_row = false;
    fn finish(current: &mut String, out: &mut Vec<String>) {
        if !current.trim().is_empty() {
            out.push(current.trim().to_string());
        }
        current.clear();
    }
    for raw in text.lines() {
        let line = raw.trim();
        let item = list_item(line);
        let row = line.starts_with('|');
        let wrapped = item.is_none()
            && !row
            && !in_row
            && !line.is_empty()
            && (!in_item || raw.starts_with([' ', '\t']))
            && current.split_whitespace().count() < MAX_WRAPPED_WORDS;
        if wrapped {
            if !current.is_empty() {
                current.push(' ');
            }
        } else {
            finish(&mut current, &mut out);
            in_item = item.is_some();
        }
        in_row = row;
        // A numbered item keeps its number, a bullet is only decoration.
        let line = item.filter(|_| line.starts_with(['-', '*', '+'])).unwrap_or(line);
        let mut chars = line.chars().peekable();
        while let Some(c) = chars.next() {
            current.push(c);
            let ends = matches!(c, '.' | '!' | '?')
                && chars.peek().is_none_or(|n| n.is_whitespace())
                && current.trim().chars().count() > 3;
            if ends {
                finish(&mut current, &mut out);
            }
        }
    }
    finish(&mut current, &mut out);
    out
}

/// One piece of a document, small enough to embed and to quote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextChunk {
    /// Position in the document, from 0.
    pub index: usize,
    /// The section heading the chunk is under, if any.
    pub heading: Option<String>,
    /// The chunk text (whole sentences).
    pub text: String,
}

/// Chunking parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkParams {
    /// Maximum words per chunk (a single longer sentence becomes its own chunk).
    pub max_words: usize,
    /// Sentences repeated at the start of the next chunk of the same section, if they fit.
    pub overlap_sentences: usize,
}

impl Default for ChunkParams {
    fn default() -> Self {
        Self { max_words: 120, overlap_sentences: 1 }
    }
}

/// Splits Markdown or plain text into chunks that never cross a heading. A leading
/// `# Title` line is not a section of its own; it is returned separately by
/// [`markdown_title`].
pub fn chunk_text(text: &str, params: ChunkParams) -> Vec<TextChunk> {
    let max_words = params.max_words.max(10);
    let mut sections: Vec<(Option<String>, String)> = vec![(None, String::new())];
    for line in text.lines() {
        let trimmed = line.trim_start();
        if trimmed.starts_with('#') {
            let heading = trimmed.trim_start_matches('#').trim().to_string();
            sections.push((Some(heading), String::new()));
        } else if let Some((_, body)) = sections.last_mut() {
            body.push_str(line);
            body.push('\n');
        }
    }
    let mut chunks = Vec::new();
    for (heading, body) in sections {
        let sentences = split_sentences(&body);
        let mut current: Vec<String> = Vec::new();
        let mut words = 0;
        let mut fresh = 0; // sentences in `current` that are not overlap
        for s in sentences {
            let w = s.split_whitespace().count();
            if words + w > max_words && fresh > 0 {
                chunks.push(TextChunk { index: chunks.len(), heading: heading.clone(), text: current.join(" ") });
                let keep = params.overlap_sentences.min(current.len());
                current = current.split_off(current.len() - keep);
                words = current.iter().map(|x| x.split_whitespace().count()).sum();
                fresh = 0;
                if words + w > max_words {
                    // No room for the overlap: the limit counts more.
                    current.clear();
                    words = 0;
                }
            }
            words += w;
            fresh += 1;
            current.push(s);
        }
        if fresh > 0 {
            chunks.push(TextChunk { index: chunks.len(), heading: heading.clone(), text: current.join(" ") });
        }
    }
    chunks
}

/// The first `# Heading` of a Markdown document, if it has one.
pub fn markdown_title(text: &str) -> Option<String> {
    text.lines()
        .map(str::trim)
        .find(|l| !l.is_empty())
        .filter(|l| l.starts_with("# "))
        .map(|l| l.trim_start_matches('#').trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenize_drops_stopwords_and_stems() {
        assert_eq!(tokenize("The replicas are rotating keys"), vec!["replica", "rotat", "key"]);
        assert_eq!(tokenize("How do I rotate a key?"), vec!["rotat", "key"]);
        assert!(tokenize("a an the of").is_empty());
        assert_eq!(tokenize("TLS 1.3, mTLS!"), vec!["tls", "mtl"]);
    }

    #[test]
    fn stem_is_conservative() {
        assert_eq!(stem("policies"), "policy");
        assert_eq!(stem("class"), "class");
        assert_eq!(stem("status"), "status");
        assert_eq!(stem("created"), "creat");
        assert_eq!(stem("create"), "creat");
        assert_eq!(stem("go"), "go");
    }

    #[test]
    fn sentences_split_on_punctuation_and_list_items() {
        let s = split_sentences("First one. Second one? Yes!\n- item one\n- item two\nVersion 1.2 is out.");
        assert_eq!(s, vec!["First one.", "Second one?", "Yes!", "item one", "item two", "Version 1.2 is out."]);
    }

    #[test]
    fn wrapped_lines_are_one_sentence() {
        let s = split_sentences("Snapshots are kept unless the policy is off,\nin which case they are deleted [1].");
        assert_eq!(s, ["Snapshots are kept unless the policy is off, in which case they are deleted [1]."]);
        let s = split_sentences("One line\r\nand its end. Two\n\nA paragraph\n1. first\n2) second\n   goes on\nPlain.");
        assert_eq!(s, ["One line and its end.", "Two", "A paragraph", "1. first", "2) second goes on", "Plain."]);
        // Only a marker followed by a space is a marker.
        assert_eq!(split_sentences("**Bold** text at\n-5 degrees"), ["**Bold** text at -5 degrees"]);
        assert_eq!(
            split_sentences("| a | b |\n|---|---|\n| 1 | 2 |\nText."),
            ["| a | b |", "|---|---|", "| 1 | 2 |", "Text."]
        );
    }

    #[test]
    fn text_without_full_stops_does_not_become_one_huge_sentence() {
        let log = "2026-01-01 host up and running fine\n".repeat(500);
        let sentences = split_sentences(&log);
        assert!(sentences.iter().all(|s| s.split_whitespace().count() < 90), "{}", sentences.len());
        let chunks = chunk_text(&log, ChunkParams::default());
        assert!(chunks.iter().all(|c| c.text.split_whitespace().count() <= 120));
    }

    #[test]
    fn chunks_respect_headings_word_limit_and_overlap() {
        let mut doc = String::from("# Title\n\nIntro sentence here.\n\n## Limits\n\n");
        for i in 0..12 {
            doc.push_str(&format!("Sentence number {i} has exactly seven words. "));
        }
        doc.push_str("\n\n## Other\n\nShort section.\n");
        let chunks = chunk_text(&doc, ChunkParams { max_words: 25, overlap_sentences: 1 });
        assert_eq!(chunks[0].heading.as_deref(), Some("Title"));
        assert_eq!(chunks[0].text, "Intro sentence here.");
        let limits: Vec<&TextChunk> = chunks.iter().filter(|c| c.heading.as_deref() == Some("Limits")).collect();
        assert!(limits.len() >= 4);
        for c in &limits {
            assert!(c.text.split_whitespace().count() <= 25, "{}", c.text);
        }
        // overlap: the last sentence of a chunk starts the next one
        let last_of_first = split_sentences(&limits[0].text).pop().unwrap();
        assert!(limits[1].text.starts_with(&last_of_first));
        assert_eq!(chunks.last().unwrap().text, "Short section.");
        let idx: Vec<usize> = chunks.iter().map(|c| c.index).collect();
        assert_eq!(idx, (0..chunks.len()).collect::<Vec<_>>());
    }

    #[test]
    fn long_sentence_becomes_its_own_chunk() {
        let long = "word ".repeat(50) + ".";
        let chunks = chunk_text(
            &format!("Short one. {long} Another short."),
            ChunkParams { max_words: 20, overlap_sentences: 0 },
        );
        assert_eq!(chunks.len(), 3);
    }

    #[test]
    fn title_is_first_h1() {
        assert_eq!(markdown_title("\n# Nimbus Queues\n\ntext").as_deref(), Some("Nimbus Queues"));
        assert_eq!(markdown_title("plain text"), None);
    }
}
