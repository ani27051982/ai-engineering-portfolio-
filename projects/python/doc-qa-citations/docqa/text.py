# Author: Animesh Kumar Dubey

"""Text normalisation, sentence splitting and tokenisation."""

from __future__ import annotations

import math
import re
import unicodedata
from collections import Counter

# Stored with every document. Raised when page text, sentences, chunks or terms come out
# differently for the same bytes, so that ingesting a file again rebuilds what an older
# version of this module stored (see "Upgrading" in the README).
TEXT_VERSION = 2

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

MAX_TOKEN_CHARS = 100  # longer runs (base64, hashes) are cut: Postgres cannot index them whole
# Vowel signs, accents and joiners belong to the word around them (Hindi, for example).
_MARKS = "".join(c for c in map(chr, range(0x300, 0xFFFF))
                 if unicodedata.category(c) in ("Mn", "Mc")) + "\u200c\u200d"
_WORD_RE = re.compile(rf"[^\W_](?:[^\W_]|[{_MARKS}])*")
_ASCII_WORD_RE = re.compile(r"[a-z0-9]+")
_AFTER_DIGIT_RE = re.compile(r"(?<=\d)[²³¹⁰-⁹₀-₉①-⑳]+|[¼-¾⅐-⅞↉]")
_BULLET_RE = re.compile(r"^(?:[-*•]|\d+[.)])\s+")
_TERMINAL = ".!?:;,।॥。"

END_MARKS = ".!?।॥。"
# Abbreviations whose trailing period does not end a sentence, as whole words; "no." only
# before a number ("No. 5").
_ABBREVIATION_RE = re.compile(r"(?:^|[\s(\[\"'])(?:e\.g|i\.e|approx|incl|vs|mr|mrs|ms|dr)\.$")
_NUMBER_ABBREVIATION_RE = re.compile(r"(?:^|[\s(\[\"'])no\.$")
_SENTENCE_END_RE = re.compile(
    r"(?:[.!?।॥][\"')\]]*\s+|。[\"')\]」』]*\s*)(?=[\"'(\[]?([^\W_]))")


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


def words(text: str) -> list[str]:
    """Lowercase words of any script that separates them by spaces.

    "10⁵" gives "10" and "5", not "105", and "1½" gives "1", "1" and "2"; "m²" and "H₂O"
    are found as "m2" and "h2o". ASCII text gives exactly its [a-z0-9]+ runs.
    """
    if text.isascii():
        return _ASCII_WORD_RE.findall(text.lower())
    text = _AFTER_DIGIT_RE.sub(lambda m: " " + m.group(0), text)
    return _WORD_RE.findall(unicodedata.normalize("NFKC", text).lower())


def tokenize(text: str, *, keep_stopwords: bool = False) -> list[str]:
    """Lowercase word tokens with stopwords removed and a light stem applied."""
    tokens = words(text)
    if not keep_stopwords:
        tokens = [t for t in tokens if t not in STOPWORDS]
    return [stem(t[:MAX_TOKEN_CHARS]) for t in tokens]


def storable(text: str) -> str:
    """Text that every store and UTF-8 can hold, with the same length: Postgres refuses NUL,
    and a broken font map in a PDF can give half a surrogate pair."""
    text = text.replace("\x00", " ")
    return re.sub("[\ud800-\udfff]", "\ufffd", text)


def _is_heading(line: str, next_line: str | None) -> bool:
    """A short line with no end punctuation, followed by a line that starts a new thought."""
    if not 0 < len(line) < 60 or line[-1] in _TERMINAL or line.endswith("-"):
        return False
    if _BULLET_RE.match(line):
        return False
    return next_line is None or not next_line[:1].islower()


_EDGE_LINES = 3
_PAGE_COUNTER_RE = re.compile(
    r"^\W*([0-9]{1,6})\W*$"
    r"|\b(?:page|pages|pg\.?|p\.|seite|página|pagina)\s*([0-9]{1,6})\b"
    r"|\b([0-9]{1,6})\s*(?:of|/|von|de|di|sur)\s*[0-9]{1,6}\b", re.IGNORECASE)


def _running_line_key(line: str, page: int) -> str | None:
    """What a running header or footer has in common on every page: the line itself, with a
    page number ("Page 3 of 9", "3 / 9", "- 3 -") replaced by its distance to the page's
    position. None for a line that is a number or a value and nothing more."""
    line = " ".join(line.lower().split())
    counter = _PAGE_COUNTER_RE.search(line)
    if counter:
        start, end = counter.span(counter.lastindex)
        return f"{line[:start]}<page{int(counter.group(counter.lastindex)) - page:+d}>{line[end:]}"
    return line if re.search(r"[^\W\d_]", line) else None


def strip_repeated_lines(pages: list[str], min_pages: int = 3) -> list[str]:
    """Remove running headers and footers.

    Only lines at the very top or bottom of a page (at most three at each end) that repeat
    word for word on most pages, or differ only by the page number. A repeated line further
    in, and any line whose numbers change in another way ("10 EUR", "20 EUR"), is content.
    """
    if len(pages) < min_pages:
        return pages
    split = [page.splitlines() for page in pages]
    filled = [[i for i, line in enumerate(lines) if line.strip()] for lines in split]
    counts: Counter[str] = Counter()
    keys: list[dict[int, str | None]] = []
    for number, (lines, idx) in enumerate(zip(split, filled), start=1):
        edge = {i: _running_line_key(lines[i], number)
                for i in idx[:_EDGE_LINES] + idx[-_EDGE_LINES:]}
        keys.append(edge)
        counts.update({k for k in edge.values() if k is not None})
    threshold = max(min_pages, math.ceil(0.6 * len(pages)))

    def drop(edge: dict[int, str | None], order: list[int]) -> set[int]:
        """Lines from one end of the page inwards, up to the first that is content."""
        found = set()
        for i in order[:_EDGE_LINES]:
            if edge[i] is None or counts[edge[i]] < threshold:
                break
            found.add(i)
        return found

    result = []
    for lines, idx, edge in zip(split, filled, keys):
        gone = drop(edge, idx) | drop(edge, idx[::-1])
        result.append("\n".join(line for i, line in enumerate(lines) if i not in gone))
    return result


def _normalize_characters(raw: str) -> str:
    """NFKC (ligatures, wide letters, special spaces), but superscripts, subscripts and
    fractions stay as they are: "10⁵ N" must not be stored and quoted as "105 N", nor
    "27①" as "271"."""
    if raw.isascii():
        return raw
    keep = ("<super>", "<sub>", "<fraction>", "<circle>")
    parts = re.split(r"([^\x00-\x7f])", raw)
    parts[1::2] = [c if unicodedata.decomposition(c).startswith(keep)
                   else unicodedata.normalize("NFKC", c) for c in parts[1::2]]
    return unicodedata.normalize("NFC", "".join(parts))


def normalize_page(raw: str) -> str:
    """Turn extracted page text into clean paragraphs separated by blank lines.

    Wrapped lines are joined, hyphenated line breaks are repaired, short lines without
    end punctuation (headings) and bullet items become their own paragraphs.
    """
    text = _normalize_characters(storable(raw)).replace("\u00ad", "").replace("\t", " ")
    lines = [re.sub(r"\s+", " ", ln).strip() for ln in text.splitlines()]
    following: list[str | None] = [None] * len(lines)  # the next line that is not blank
    for i in range(len(lines) - 2, -1, -1):
        following[i] = lines[i + 1] or following[i + 1]
    paragraphs: list[str] = []
    current: list[str] = []  # pieces of the paragraph being read

    def flush() -> None:
        if current:
            paragraphs.append("".join(current))
            current.clear()

    for line, next_line in zip(lines, following):
        if not line:
            flush()
        elif _is_heading(line, next_line):
            flush()
            paragraphs.append(line)
        elif _BULLET_RE.match(line):
            flush()
            current.append(line)
        elif not current:
            current.append(line)
        elif current[-1].endswith("-") and line[:1].islower() and current[-1][-2:-1].isalpha():
            current[-1] = current[-1][:-1]
            current.append(line)
        else:
            current += [" ", line]
    flush()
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
            follower = match.group(1)
            if follower.islower():
                continue
            end = match.start() + len(match.group(0).rstrip())
            tail = body[max(start, end - 12):end].lower()
            if _ABBREVIATION_RE.search(tail) or (
                    follower.isdigit() and _NUMBER_ABBREVIATION_RE.search(tail)):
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
