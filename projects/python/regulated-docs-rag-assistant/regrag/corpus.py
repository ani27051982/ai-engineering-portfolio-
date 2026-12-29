# Corpus model and ingestion: parses Markdown policy documents with front matter, splits them
# into section-aware chunks with stable ids, and decides which document versions are in force
# on a given date.
#
# Author: Animesh Kumar Dubey

"""Documents, sections and chunks.

A document is a Markdown file with a front matter block (``doc_id``, ``title``, ``version``,
``effective_date``, ``owner``, ``supersedes``) and numbered headings (``## 4 Title`` or
``### 4.2 Title``). Every numbered heading with body text becomes a section; text before the
first numbered heading (the preamble) is not indexed. A section is split into chunks of at most
``max_words`` words on sentence boundaries, with ``overlap_sentences`` sentences repeated at the
start of the next chunk. Chunks never cross a section, so a citation always names exactly one
section. Chunk id: ``doc_id:version:section:n`` with n counted from 1.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

from .text import split_sentences, word_count

_HEADING = re.compile(r"^(#{2,6})\s+(\d+(?:\.\d+)*)\s+(.+?)\s*$")
_FRONT = re.compile(r"\A---\s*\n(.*?)\n---\s*\n", re.DOTALL)
REQUIRED_FIELDS = ("doc_id", "title", "version", "effective_date", "owner")
_DOC_ID = re.compile(r"^[a-z0-9][a-z0-9-]{1,79}$")
_VERSION = re.compile(r"^\d+(?:\.\d+){0,2}$")
_DATE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
_SUPERSEDES = re.compile(r"[a-z0-9][a-z0-9-]{1,79}:[0-9]+(?:\.[0-9]+){0,2}")


class CorpusError(ValueError):
    """A document could not be parsed."""


@dataclass(frozen=True)
class Section:
    number: str
    heading: str
    body: str


@dataclass(frozen=True)
class Chunk:
    chunk_id: str
    doc_id: str
    version: str
    section: str
    n: int
    title: str
    heading: str
    text: str
    effective_date: date
    words: int

    @property
    def index_text(self) -> str:
        """What the retrievers index: document title, section heading and chunk text."""
        return f"{self.title} {self.section} {self.heading} {self.text}"

    @property
    def marker(self) -> str:
        return f"[{self.doc_id} \u00a7{self.section}]"


@dataclass(frozen=True)
class Document:
    doc_id: str
    title: str
    version: str
    effective_date: date
    owner: str
    supersedes: str | None
    source: str
    sections: tuple[Section, ...]
    sha256: str
    chunks: tuple[Chunk, ...] = field(default=())
    body: str = field(default="", repr=False, compare=False)  # the Markdown as read, kept for the store

    @property
    def key(self) -> str:
        return f"{self.doc_id}:{self.version}"


def parse_front_matter(text: str) -> tuple[dict[str, str], str]:
    match = _FRONT.match(text)
    if not match:
        raise CorpusError("document has no front matter block")
    meta: dict[str, str] = {}
    for n, line in enumerate(match.group(1).splitlines(), start=2):
        if not line.strip():
            continue
        if ":" not in line:
            raise CorpusError(f"line {n} of the front matter is not 'key: value'")
        key, value = line.split(":", 1)
        meta[key.strip()] = value.strip()
    return meta, text[match.end():]


def parse_sections(body: str) -> list[Section]:
    sections: list[Section] = []
    current: tuple[str, str] | None = None
    lines: list[str] = []

    def flush() -> None:
        if current is not None:
            text = "\n".join(lines).strip()
            if text:
                sections.append(Section(current[0], current[1], text))

    for line in body.splitlines():
        m = _HEADING.match(line)
        if m:
            flush()
            current, lines = (m.group(2), m.group(3)), []
        elif line.startswith("#"):
            # an unnumbered heading (the H1 title) ends the previous section and starts the preamble
            flush()
            current, lines = None, []
        else:
            lines.append(line)
    flush()
    numbers = [s.number for s in sections]
    if len(numbers) != len(set(numbers)):
        raise CorpusError("duplicate section numbers")
    return sections


def chunk_section(section: Section, max_words: int, overlap_sentences: int) -> list[str]:
    """Pack sentences into chunks of at most ``max_words`` words; one sentence longer than that
    becomes a chunk of its own. The last ``overlap_sentences`` sentences of a chunk open the next."""
    sentences = split_sentences(section.body)
    if word_count(section.body) <= max_words:
        return [" ".join(sentences)]
    chunks: list[list[str]] = []
    current: list[str] = []
    for sentence in sentences:
        if current and word_count(" ".join(current + [sentence])) > max_words:
            chunks.append(current)
            keep = current[-overlap_sentences:] if overlap_sentences else []
            # never let the overlap alone fill the next chunk
            if word_count(" ".join(keep + [sentence])) > max_words:
                keep = []
            current = list(keep)
        current.append(sentence)
    if current:
        chunks.append(current)
    return [" ".join(c) for c in chunks]


def parse_document(text: str, source: str = "<upload>", *, max_words: int = 160,
                   overlap_sentences: int = 1, new: bool = False) -> Document:
    """``new`` applies all of data/SPEC.md to a document that comes in. Documents that are stored
    already are read without it, because an earlier version accepted more."""
    meta, body = parse_front_matter(text)
    missing = [f for f in REQUIRED_FIELDS if not meta.get(f)]
    if missing:
        raise CorpusError(f"front matter is missing {', '.join(missing)}")
    if not _DOC_ID.match(meta["doc_id"]):
        raise CorpusError("doc_id must be lower case letters, digits and hyphens")
    if not _VERSION.match(meta["version"]):
        raise CorpusError("version must look like 1, 1.2 or 1.2.3")
    try:
        effective = date.fromisoformat(meta["effective_date"])
    except ValueError:
        raise CorpusError("effective_date must be YYYY-MM-DD") from None
    if new:
        if not _DATE.fullmatch(meta["effective_date"]):
            raise CorpusError("effective_date must be YYYY-MM-DD")
        if meta.get("supersedes") and not _SUPERSEDES.fullmatch(meta["supersedes"]):
            raise CorpusError("supersedes must be empty or doc_id:version")
    sections = parse_sections(body)
    if not sections:
        raise CorpusError("document has no numbered sections with text")
    if new and not all(number.isascii() for number in (meta["version"], *(s.number for s in sections))):
        raise CorpusError("version and section numbers must use the digits 0 to 9")
    chunks: list[Chunk] = []
    for s in sections:
        for n, chunk_text in enumerate(chunk_section(s, max_words, overlap_sentences), start=1):
            chunks.append(
                Chunk(
                    chunk_id=f"{meta['doc_id']}:{meta['version']}:{s.number}:{n}",
                    doc_id=meta["doc_id"],
                    version=meta["version"],
                    section=s.number,
                    n=n,
                    title=meta["title"],
                    heading=s.heading,
                    text=chunk_text,
                    effective_date=effective,
                    words=word_count(chunk_text),
                )
            )
    return Document(
        doc_id=meta["doc_id"],
        title=meta["title"],
        version=meta["version"],
        effective_date=effective,
        owner=meta["owner"],
        supersedes=meta.get("supersedes") or None,
        source=source,
        sections=tuple(sections),
        sha256=hashlib.sha256(text.encode("utf-8")).hexdigest(),
        chunks=tuple(chunks),
        body=text,
    )


def load_corpus(folder: str | Path, *, max_words: int = 160, overlap_sentences: int = 1) -> list[Document]:
    paths = sorted(Path(folder).glob("*.md"))
    docs = []
    for p in paths:
        try:
            docs.append(parse_document(p.read_text(encoding="utf-8"), p.name, max_words=max_words,
                                       overlap_sentences=overlap_sentences, new=True))
        except CorpusError as exc:
            raise CorpusError(f"{p.name}: {exc}") from exc
    keys = [d.key for d in docs]
    if len(keys) != len(set(keys)):
        raise CorpusError("two files share the same doc_id and version")
    return docs


def _version_key(version: str) -> tuple[tuple[int, str], ...]:
    """Orders versions part by part as numbers without ``int()``, which refuses very long ones."""
    parts = [p.lstrip("0") for p in version.split(".")]
    return tuple((len(p), p) for p in parts)


def in_force(docs: list[Document], as_of: date) -> set[str]:
    """Keys (doc_id:version) of the versions in force on ``as_of``: for each doc_id, the version
    with the latest effective date on or before that day (ties broken by the higher version),
    unless another version that is effective by then names it in ``supersedes``. A version of the
    same doc_id that names it takes its place; otherwise the doc_id has no version in force.
    Two versions that name each other have no effect on each other (data/SPEC.md)."""
    effective = {d.key: d for d in docs if d.effective_date <= as_of}
    replaced_by: dict[str, list[Document]] = {}
    for d in effective.values():
        old = effective.get(d.supersedes or "")
        if old is not None and old.key != d.key and old.supersedes != d.key:
            replaced_by.setdefault(old.key, []).append(d)

    def order(d: Document):
        return d.effective_date, _version_key(d.version)

    current: dict[str, Document] = {}
    for d in effective.values():
        if d.doc_id not in current or order(d) > order(current[d.doc_id]):
            current[d.doc_id] = d
    out: set[str] = set()
    for d in current.values():
        seen: set[str] = set()
        while d is not None and d.key in replaced_by and d.key not in seen:
            seen.add(d.key)
            same_doc = [n for n in replaced_by[d.key] if n.doc_id == d.doc_id]
            d = max(same_doc, key=order) if same_doc else None
        if d is not None:
            out.add(d.key)
    return out


def corpus_version(docs: list[Document]) -> str:
    """A short hash over every document's content hash: changes whenever the corpus changes.
    Cache keys include it, so a re-index invalidates cached answers without a counter."""
    h = hashlib.sha256()
    for d in sorted(docs, key=lambda d: d.key):
        h.update(f"{d.key}={d.sha256};".encode())
    return h.hexdigest()[:16]
