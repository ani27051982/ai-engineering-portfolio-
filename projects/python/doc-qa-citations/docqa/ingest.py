# Author: Animesh Kumar Dubey

"""Document loading (PDF, Markdown, plain text) and sentence based chunking."""

from __future__ import annotations

import hashlib
import io
import re
import time
from dataclasses import dataclass
from pathlib import Path

from pypdf import PdfReader
from pypdf.errors import DependencyError, PyPdfError

from .text import normalize_page, slugify, split_sentences, storable, strip_repeated_lines

SUPPORTED = {".pdf": "application/pdf", ".md": "text/markdown", ".markdown": "text/markdown",
             ".txt": "text/plain"}
MAX_TITLE_CHARS = 300


class IngestError(ValueError):
    """The file cannot be ingested (unsupported type, unreadable, too large or no text)."""


@dataclass(frozen=True)
class ParseLimits:
    """What one file may cost. A small PDF can hold tens of thousands of pages that share
    one content stream, so the size of the file alone bounds neither time nor memory."""

    pdf_pages: int = 2000
    chars: int = 5_000_000
    seconds: float = 60.0


@dataclass(frozen=True)
class ParsedDocument:
    title: str
    slug: str
    source: str
    content_type: str
    sha256: str
    pages: list[str]  # normalised text, index 0 is page 1


@dataclass(frozen=True)
class Chunk:
    page: int
    ord: int
    start: int  # character offsets into the normalised page text
    end: int
    text: str


def content_hash(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _title_from_name(filename: str) -> str:
    stem = Path(filename).stem.replace("_", " ").replace("-", " ").strip()
    return stem[:1].upper() + stem[1:] if stem else "Untitled"


def check_supported(filename: str) -> str:
    """The file name's suffix, or an IngestError for a type that cannot be read."""
    suffix = Path(filename).suffix.lower()
    if suffix not in SUPPORTED:
        raise IngestError(f"unsupported file type {suffix or '(none)'}; use .pdf, .md or .txt")
    return suffix


def _check_length(chars: int, limits: ParseLimits) -> None:
    if chars > limits.chars:
        raise IngestError(f"more than {limits.chars} characters of text (MAX_DOCUMENT_CHARS)")


def _load_pdf(data: bytes, limits: ParseLimits) -> tuple[str | None, list[str]]:
    deadline = time.monotonic() + limits.seconds

    def in_time(*_: object) -> None:  # pypdf calls it before every operator of a page
        if time.monotonic() > deadline:
            raise IngestError(f"reading the PDF took longer than {limits.seconds:g} s "
                              "(PARSE_TIMEOUT_S)")

    raw_pages: list[str] = []
    chars = 0
    try:
        reader = PdfReader(io.BytesIO(data))
        if len(reader.pages) > limits.pdf_pages:
            raise IngestError(f"more than {limits.pdf_pages} pages (MAX_PDF_PAGES)")
        for page in reader.pages:
            in_time()
            raw_pages.append(page.extract_text(visitor_operand_before=in_time) or "")
            chars += len(raw_pages[-1])
            _check_length(chars, limits)
        title = reader.metadata.title if reader.metadata else None
    except IngestError:
        raise
    except DependencyError as exc:
        raise IngestError("cannot read PDF: it is encrypted with AES, which this service "
                          "does not decrypt; save it without protection") from exc
    # A damaged file can fail anywhere in the parser, not only with pypdf's own errors.
    except (PyPdfError, ValueError, KeyError, TypeError, AttributeError, IndexError,
            RecursionError, NotImplementedError, ArithmeticError) as exc:
        raise IngestError(f"cannot read PDF: {exc}") from exc
    return (str(title).strip() or None) if title else None, raw_pages


_MD_LINK = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")


def _markdown_to_text(text: str) -> tuple[str | None, str]:
    title = None
    lines = []
    in_fence = False
    for line in text.splitlines():
        if line.strip().startswith("```"):
            in_fence = not in_fence
            continue
        heading = re.match(r"^\s{0,3}#{1,6}\s+(.*?)\s*#*\s*$", line)
        if heading and not in_fence:
            if title is None and line.lstrip().startswith("# "):
                title = heading.group(1)
            # Blank lines around headings keep them as separate paragraphs.
            lines.extend(["", heading.group(1), ""])
            continue
        line = _MD_LINK.sub(r"\1", line)
        line = re.sub(r"(\*\*|__|`)", "", line)
        lines.append(line)
    return title, "\n".join(lines)


def parse_document(data: bytes, filename: str,
                   limits: ParseLimits = ParseLimits()) -> ParsedDocument:
    suffix = check_supported(filename)
    title: str | None = None
    if suffix == ".pdf":
        title, raw_pages = _load_pdf(data, limits)
        raw_pages = strip_repeated_lines(raw_pages)
    else:
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError as exc:
            raise IngestError("text files must be UTF-8") from exc
        _check_length(len(text), limits)
        if suffix in {".md", ".markdown"}:
            title, text = _markdown_to_text(text)
        raw_pages = text.split("\f")  # a form feed marks a page break in text files
    pages = [normalize_page(p) for p in raw_pages]
    if not any(p.strip() for p in pages):
        raise IngestError("no extractable text (scanned PDFs need OCR, which is not supported)")
    return ParsedDocument(
        title=" ".join(storable(title or "").split())[:MAX_TITLE_CHARS]
        or _title_from_name(filename),
        slug=slugify(Path(filename).stem),
        source=Path(filename).name,
        content_type=SUPPORTED[suffix],
        sha256=content_hash(data),
        pages=pages,
    )


def _word_windows(text: str, start: int, end: int, max_words: int) -> list[tuple[int, int]]:
    words = [m.span() for m in re.finditer(r"\S+", text[start:end])]
    return [
        (start + words[i][0], start + words[min(i + max_words, len(words)) - 1][1])
        for i in range(0, len(words), max_words)
    ]


def chunk_page(text: str, page: int, max_words: int = 120, overlap: int = 1) -> list[Chunk]:
    """Group whole sentences into chunks of at most ``max_words`` words.

    Each chunk after the first repeats the last ``overlap`` sentences of the previous
    one. Chunks never cross a page boundary, so every chunk cites exactly one page.
    """
    spans: list[tuple[int, int]] = []
    for s, e in split_sentences(text):
        if len(text[s:e].split()) > max_words:
            spans.extend(_word_windows(text, s, e, max_words))
        else:
            spans.append((s, e))
    chunks: list[Chunk] = []
    i = 0
    while i < len(spans):
        j = i
        words = 0
        while j < len(spans):
            n = len(text[spans[j][0]:spans[j][1]].split())
            if j > i and words + n > max_words:
                break
            words += n
            j += 1
        start, end = spans[i][0], spans[j - 1][1]
        chunks.append(Chunk(page, len(chunks), start, end, text[start:end]))
        if j >= len(spans):
            break
        i = max(j - overlap, i + 1)
    return chunks


def iter_files(paths: list[Path], recursive: bool = False) -> list[Path]:
    """Expand directories into supported files, in a stable order."""
    found: list[Path] = []
    for path in paths:
        if path.is_dir():
            pattern = "**/*" if recursive else "*"
            found.extend(sorted(p for p in path.glob(pattern)
                                if p.is_file() and p.suffix.lower() in SUPPORTED))
        else:
            found.append(path)
    return found
