# Author: Animesh Kumar Dubey

"""Markdown documents to section aware chunks.

A document is parsed into its front matter (id, title, type, entity) and its ``##``
sections. A chunk never crosses a section; a long section is split on sentence
boundaries so that no chunk exceeds the token budget. Each chunk carries the document
title and section heading as a prefix, so it reads on its own in a prompt.
"""

from __future__ import annotations

import re
from dataclasses import dataclass

from .models import Chunk, Document
from .text import count_tokens, sha256_text, split_sentences


@dataclass(frozen=True)
class ParsedDocument:
    meta: dict[str, str]
    title: str
    sections: list[tuple[str, str]]  # (heading, body)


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
    for line in body.splitlines():
        heading = re.match(r"^(#{1,6})\s+(.*)$", line)
        if heading and len(heading.group(1)) == 1:
            title = title or heading.group(2).strip()
            continue
        if heading:
            sections.append((heading.group(2).strip(), []))
            continue
        sections[-1][1].append(line)
    cleaned = [(h, re.sub(r"\s+", " ", " ".join(lines)).strip()) for h, lines in sections]
    return ParsedDocument(meta=meta, title=title, sections=[(h, b) for h, b in cleaned if b])


def make_document(text: str, *, source: str = "", doc_id: str | None = None) -> Document:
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
    for heading, body in parsed.sections:
        prefix = f"{doc.title}" + (f" / {heading}" if heading else "") + "\n"
        budget = max(20, max_tokens - count_tokens(prefix))
        current: list[str] = []
        current_tokens = 0
        for sentence in split_sentences(body):
            tokens = count_tokens(sentence)
            if current and current_tokens + tokens > budget:
                chunks.append(_chunk(doc, len(chunks), heading, prefix + " ".join(current)))
                current, current_tokens = [], 0
            current.append(sentence)
            current_tokens += tokens
        if current:
            chunks.append(_chunk(doc, len(chunks), heading, prefix + " ".join(current)))
    return chunks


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
