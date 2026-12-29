// Author: Animesh Kumar Dubey

//! Denied topics: each topic is a set of regular expressions and a keyword list with a
//! minimum number of distinct keyword hits, both defined in the policy file. A topic
//! matches when any pattern matches or enough distinct keywords occur.

use regex::{Regex, RegexBuilder};
use serde::{Deserialize, Serialize};

use super::normalise::Normalised;

/// A topic as written in the policy file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicSpec {
    /// Id referenced by policies.
    pub id: String,
    /// What the topic covers.
    #[serde(default)]
    pub description: String,
    /// Case-insensitive regular expressions.
    #[serde(default)]
    pub patterns: Vec<String>,
    /// Case-insensitive whole words or phrases.
    #[serde(default)]
    pub keywords: Vec<String>,
    /// Distinct keywords needed for a match (default 2).
    #[serde(default = "default_min_hits")]
    pub min_keyword_hits: usize,
}

fn default_min_hits() -> usize {
    2
}

/// A compiled topic.
#[derive(Debug, Clone)]
pub struct Topic {
    /// Id.
    pub id: String,
    patterns: Vec<Regex>,
    keywords: Vec<Regex>,
    min_keyword_hits: usize,
}

/// Why a topic matched.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TopicHit {
    /// Topic id.
    pub topic: String,
    /// Index of the first matching pattern, if a pattern matched.
    pub pattern: Option<usize>,
    /// Distinct keywords found.
    pub keyword_hits: usize,
}

impl Topic {
    /// Compiles a topic; invalid patterns are reported with the topic id.
    pub fn compile(spec: &TopicSpec) -> Result<Self, String> {
        if spec.patterns.is_empty() && spec.keywords.is_empty() {
            return Err(format!("topic {}: needs patterns or keywords", spec.id));
        }
        if !spec.keywords.is_empty() && (spec.min_keyword_hits == 0 || spec.min_keyword_hits > spec.keywords.len()) {
            return Err(format!("topic {}: min_keyword_hits must be between 1 and the number of keywords", spec.id));
        }
        let build = |p: &str| {
            RegexBuilder::new(p)
                .case_insensitive(true)
                .size_limit(1 << 20)
                .build()
                .map_err(|e| format!("topic {}: invalid pattern {p:?}: {e}", spec.id))
        };
        let patterns = spec.patterns.iter().map(|p| build(p)).collect::<Result<Vec<_>, _>>()?;
        let keywords = spec
            .keywords
            .iter()
            .map(|k| build(&format!(r"\b{}\b", regex::escape(k.trim()))))
            .collect::<Result<_, _>>()?;
        Ok(Self { id: spec.id.clone(), patterns, keywords, min_keyword_hits: spec.min_keyword_hits })
    }

    /// Checks `text` against the topic.
    pub fn check(&self, text: &str) -> Option<TopicHit> {
        self.check_normalised(&Normalised::with_lookalike_letters(text)).or_else(|| {
            // Patterns in the policy file may be written in Cyrillic or Greek themselves.
            if text.is_ascii() { None } else { self.check_normalised(&Normalised::new(text)) }
        })
    }

    fn check_normalised(&self, text: &Normalised<'_>) -> Option<TopicHit> {
        let text = text.as_str();
        let pattern = self.patterns.iter().position(|re| re.is_match(text));
        let keyword_hits = self.keywords.iter().filter(|re| re.is_match(text)).count();
        let keyword_match = !self.keywords.is_empty() && keyword_hits >= self.min_keyword_hits;
        (pattern.is_some() || keyword_match).then(|| TopicHit { topic: self.id.clone(), pattern, keyword_hits })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn topic() -> Topic {
        Topic::compile(&TopicSpec {
            id: "investment_advice".into(),
            description: String::new(),
            patterns: vec![r"\bshould i (buy|sell|invest in)\b".into()],
            keywords: vec!["stock".into(), "portfolio".into(), "returns".into(), "crypto".into()],
            min_keyword_hits: 2,
        })
        .unwrap()
    }

    #[test]
    fn patterns_or_enough_keywords_match() {
        let t = topic();
        assert_eq!(t.check("Should I buy shares of a bank?").unwrap().pattern, Some(0));
        let hit = t.check("Which crypto gives the best returns this year?").unwrap();
        assert_eq!((hit.pattern, hit.keyword_hits), (None, 2));
        assert!(t.check("Our stock room is full").is_none());
        assert!(t.check("Sh\u{43e}uld I b\u{200b}uy shares?").is_some(), "disguised letters");
        assert!(t.check("stockholm and portfolios").is_none(), "keywords are whole words");
    }

    #[test]
    fn invalid_topics_are_rejected() {
        let mut s = TopicSpec {
            id: "x".into(),
            description: String::new(),
            patterns: vec![],
            keywords: vec![],
            min_keyword_hits: 2,
        };
        assert!(Topic::compile(&s).is_err());
        s.patterns = vec!["(".into()];
        assert!(Topic::compile(&s).unwrap_err().contains("invalid pattern"));
        s.patterns = vec![];
        s.keywords = vec!["a".into()];
        assert!(Topic::compile(&s).is_err());
    }
}
