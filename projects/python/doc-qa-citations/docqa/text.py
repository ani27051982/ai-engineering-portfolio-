# Author: Animesh Kumar Dubey

"""Text normalisation, sentence splitting and tokenisation."""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter

STOPWORDS = frozenset(
    """
    a about above after again against all am an and any are as at be because been before being
    below between both but by can could did do does doing down during each few for from further
    had has have having he her here hers herself him himself his how i if in into is it its itself
    just me more most my myself no nor not of off on once only or other our ours ourselves out over
    own same she should so some such than that the their theirs them themselves then there these
    they this those through to too under until up very was we were what when where which while who
    whom why will with would you your yours yourself yourselves
    also may must per many much get gets use used using within without whether
    """.split()
)

_TOKEN_RE = re.compile(r"[a-z0-9]+")
_BULLET_RE = re.compile(r"^(?:[-*•]|\d+[.)])\s+")
_TERMINAL = ".!?:;,"

# Abbreviations whose trailing period does not end a sentence.
_ABBREVIATIONS = ("e.g.", "i.e.", "etc.", "approx.", "incl.", "no.", "vs.", "mr.", "ms.", "dr.")
_SENTENCE_END_RE = re.compile(r"[.!?][\"')\]]*\s+(?=[\"'(\[]?[A-Z0-9])")


def stem(word: str) -> str:
    """A light suffix stripper (not a full stemmer): plural, -ing, -ed and final -e."""
    if len(word) <= 3 or word.isdigit():
        return word
    if word.endswith("ies") and len(word) > 4:
        word = word[:-3] + "y"
    elif word.endswith("s") and not word.endswith(("ss", "us", "is")):
        word = word[:-1]
    if word.endswith("ing") and len(word) > 5:
        word = word[:-3]
    elif word.endswith("ed") and len(word) > 4:
        word = word[:-2]
    if word.endswith("e") and len(word) > 3:
        word = word[:-1]
    return word


def tokenize(text: str, *, keep_stopwords: bool = False) -> list[str]:
    """Lowercase word tokens with stopwords removed and a light stem applied."""
    tokens = _TOKEN_RE.findall(text.lower())
    if not keep_stopwords:
        tokens = [t for t in tokens if t not in STOPWORDS]
    return [stem(t) for t in tokens]


def _is_heading(line: str, next_line: str | None) -> bool:
    """A short line with no end punctuation, followed by a line that starts a new thought."""
    if not 0 < len(line) < 60 or line[-1] in _TERMINAL or line.endswith("-"):
        return False
    if _BULLET_RE.match(line):
        return False
    return next_line is None or not next_line[:1].islower()


def strip_repeated_lines(pages: list[str], min_pages: int = 3) -> list[str]:
    """Remove running headers and footers: lines that repeat (digits ignored) on most pages."""
    if len(pages) < min_pages:
        return pages

    def key(line: str) -> str:
        return re.sub(r"\d+", "#", line.strip().lower())

    counts: Counter[str] = Counter()
    for page in pages:
        counts.update({key(line) for line in page.splitlines() if line.strip()})
    threshold = max(min_pages, math.ceil(0.6 * len(pages)))
    repeated = {k for k, c in counts.items() if c >= threshold}
    return [
        "\n".join(line for line in page.splitlines() if key(line) not in repeated)
        for page in pages
    ]


def normalize_page(raw: str) -> str:
    """Turn extracted page text into clean paragraphs separated by blank lines.

    Wrapped lines are joined, hyphenated line breaks are repaired, short lines without
    end punctuation (headings) and bullet items become their own paragraphs.
    """
    text = unicodedata.normalize("NFKC", raw).replace("\u00ad", "").replace("\t", " ")
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in text.splitlines()]
    paragraphs: list[str] = []
    current = ""
    for i, line in enumerate(lines):
        if not line:
            if current:
                paragraphs.append(current)
                current = ""
            continue
        next_line = next((ln for ln in lines[i + 1:] if ln), None)
        if _is_heading(line, next_line):
            if current:
                paragraphs.append(current)
            paragraphs.append(line)
            current = ""
        elif _BULLET_RE.match(line):
            if current:
                paragraphs.append(current)
            current = line
        elif not current:
            current = line
        elif current.endswith("-") and line[:1].islower() and current[-2:-1].isalpha():
            current = current[:-1] + line
        else:
            current = f"{current} {line}"
    if current:
        paragraphs.append(current)
    return "\n\n".join(paragraphs)


def split_sentences(text: str) -> list[tuple[int, int]]:
    """Return (start, end) character spans of sentences in ``text``.

    Paragraph breaks (blank lines) always end a sentence. Spans exclude surrounding
    whitespace, so ``text[start:end]`` is the sentence itself.
    """
    spans: list[tuple[int, int]] = []
    for para in re.finditer(r"[^\n]+(?:\n(?!\n)[^\n]+)*", text):
        base = para.start()
        body = para.group(0)
        start = 0
        for match in _SENTENCE_END_RE.finditer(body):
            end = match.start() + len(match.group(0).rstrip())
            candidate = body[start:end].strip()
            if candidate.lower().endswith(_ABBREVIATIONS):
                continue
            spans.append(_trim(base, body, start, end))
            start = match.end()
        if body[start:].strip():
            spans.append(_trim(base, body, start, len(body)))
    return spans


def _trim(base: int, body: str, start: int, end: int) -> tuple[int, int]:
    while start < end and body[start].isspace():
        start += 1
    while end > start and body[end - 1].isspace():
        end -= 1
    return base + start, base + end


def sentences(text: str) -> list[str]:
    return [text[s:e] for s, e in split_sentences(text)]


def slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    return slug or "document"
