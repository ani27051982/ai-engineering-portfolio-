# Author: Animesh Kumar Dubey

"""Markdown documents to section aware chunks.

A document is parsed into its front matter (id, title, type, entity) and its ``##``
sections. A chunk never crosses a section; a long section is split on sentence
boundaries, and also between list items, table rows and lines of a code block, so that no
chunk exceeds the token budget. A single piece longer than the budget is cut between words.
Each chunk carries the document title and section heading as a prefix (shortened when they
would take more than half the budget), so it reads on its own in a prompt.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from .models import Chunk, Document
from .text import count_tokens, sha256_text, split_sentences

CODE = "\x00"  # marks a line of a fenced code block while parsing (documents cannot contain it)


@dataclass(frozen=True)
class ParsedDocument:
    meta: dict[str, str]
    title: str
    sections: list[tuple[str, str]]  # (heading, body on one line)
    # per section: its paragraphs, list items, table rows and code lines, in order
    blocks: list[list[str]] = field(default_factory=list)


# "- item", "* item", "1. item", "| table row"
_LINE_BLOCK = re.compile(r"^\s*(?:[-*+]\s|\d{1,9}[.)]\s|\|)")
_FENCE = re.compile(r"^ {0,3}(`{3,}|~{3,})")
# characters per token of the budget: a guard for text the token estimate counts too low
# (long identifiers, base64, languages written without spaces)
_CHARS_PER_TOKEN = 12


def parse_markdown(text: str) -> ParsedDocument:
    meta: dict[str, str] = {}
    body = text
    if text.startswith("---\n"):
        header, sep, rest = text[4:].partition("\n---\n")
        if sep:
            body = rest
            for line in header.splitlines():
                key, colon, value = line.partition(":")
                if colon:
                    meta[key.strip()] = value.strip()
    title = meta.get("title", "")
    sections: list[tuple[str, list[str]]] = [("", [])]
    fence = ""
    for line in body.splitlines():
        mark = _FENCE.match(line)
        if mark and not fence:
            fence = mark.group(1)
        elif mark and mark.group(1).startswith(fence) and not line.strip().strip(fence[0]):
            fence = ""
        elif fence:
            sections[-1][1].append(CODE + line)  # "# ..." in a code block is not a heading
            continue
        heading = None if mark else re.match(r"^(#{1,6})\s+(.*)$", line)
        if heading and len(heading.group(1)) == 1:
            title = title or heading.group(2).strip()
            continue
        if heading:
            sections.append((heading.group(2).strip(), []))
            continue
        sections[-1][1].append(line)
    kept = [(h, blocks) for h, blocks in ((h, _blocks(lines)) for h, lines in sections) if blocks]
    return ParsedDocument(
        meta=meta, title=title, sections=[(h, " ".join(b)) for h, b in kept], blocks=[b for _, b in kept]
    )


def _blocks(lines: list[str]) -> list[str]:
    """Wrapped paragraph lines joined; list items, table rows and code lines on their own."""
    blocks: list[list[str]] = [[]]
    for line in lines:
        code = line.startswith(CODE)
        text = " ".join(line.removeprefix(CODE).split())
        if code or not text or _LINE_BLOCK.match(line):
            blocks.append([])
        if text:
            blocks[-1].append(text)
        if code:
            blocks.append([])
    return [" ".join(b) for b in blocks if b]


def make_document(text: str, *, source: str = "", doc_id: str | None = None) -> Document:
    if "\x00" in text:
        raise ValueError("document contains a NUL character")
    parsed = parse_markdown(text)
    resolved_id = doc_id or parsed.meta.get("id") or re.sub(r"[^a-z0-9-]+", "-", source.lower()).strip("-")
    if not resolved_id:
        raise ValueError("document has no id (front matter id or a source name)")
    if not re.fullmatch(r"[a-z0-9][a-z0-9._-]{0,99}", resolved_id):
        raise ValueError(f"invalid document id {resolved_id!r}")
    return Document(
        doc_id=resolved_id,
        title=parsed.title or resolved_id,
        doc_type=parsed.meta.get("type", "document"),
        entity=parsed.meta.get("entity") or None,
        content=text,
        content_hash=sha256_text(text),
        source=source,
    )


def chunk_document(doc: Document, max_tokens: int = 160) -> list[Chunk]:
    parsed = parse_markdown(doc.content)
    chunks: list[Chunk] = []
    for (heading, _), blocks in zip(parsed.sections, parsed.blocks, strict=True):
        prefix = _prefix(doc.title, heading, max_tokens)
        budget = max(1, max_tokens - count_tokens(prefix))
        max_chars = budget * _CHARS_PER_TOKEN
        current: list[str] = []
        current_tokens = current_chars = 0
        for sentence in (p for b in blocks for s in split_sentences(b) for p in _pieces(s, budget, max_chars)):
            tokens, chars = count_tokens(sentence), len(sentence) + 1
            if current and (current_tokens + tokens > budget or current_chars + chars > max_chars):
                chunks.append(_chunk(doc, len(chunks), heading, prefix + " ".join(current)))
                current, current_tokens, current_chars = [], 0, 0
            current.append(sentence)
            current_tokens += tokens
            current_chars += chars
        if current:
            chunks.append(_chunk(doc, len(chunks), heading, prefix + " ".join(current)))
    return chunks


def _prefix(title: str, heading: str, max_tokens: int) -> str:
    text = title + (f" / {heading}" if heading else "")
    limit = max(1, max_tokens // 2)
    if count_tokens(text) > limit or len(text) > limit * _CHARS_PER_TOKEN:
        text = _pieces(text, limit, limit * _CHARS_PER_TOKEN)[0]
    return text + "\n"


def _pieces(sentence: str, budget: int, max_chars: int) -> list[str]:
    """The sentence, cut between words (or inside a word that is too long on its own) when it
    has more than ``budget`` tokens or ``max_chars`` characters."""
    if count_tokens(sentence) <= budget and len(sentence) <= max_chars:
        return [sentence]
    words: list[str] = []
    for word in sentence.split():
        if count_tokens(word) <= budget and len(word) <= max_chars:
            words.append(word)
        else:  # one character is at most one token, so ``budget`` characters always fit
            words += [word[i : i + budget] for i in range(0, len(word), budget)]
    pieces: list[list[str]] = [[]]
    tokens = chars = 0
    for word in words:
        n = count_tokens(word)
        if pieces[-1] and (tokens + n > budget or chars + len(word) + 1 > max_chars):
            pieces.append([])
            tokens = chars = 0
        pieces[-1].append(word)
        tokens += n
        chars += len(word) + 1
    return [" ".join(p) for p in pieces]


def _chunk(doc: Document, ordinal: int, section: str, text: str) -> Chunk:
    return Chunk(
        chunk_id=f"{doc.doc_id}#{ordinal}",
        doc_id=doc.doc_id,
        ordinal=ordinal,
        section=section,
        text=text,
        tokens=count_tokens(text),
    )


def chunk_body(chunk: Chunk) -> str:
    """The chunk text without its title / section prefix line."""
    return chunk.text.split("\n", 1)[1] if "\n" in chunk.text else chunk.text


def content_hash_of(chunk_text: str) -> str:
    return sha256_text(chunk_text)
