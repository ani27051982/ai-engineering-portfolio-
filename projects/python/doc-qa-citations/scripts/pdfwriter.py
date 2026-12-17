# Author: Animesh Kumar Dubey

"""A small, dependency free PDF 1.4 writer for the sample corpus.

It lays out plain text with the built in Helvetica fonts (no embedding needed),
wraps paragraphs using the standard Helvetica glyph widths, and writes one page
per source page. Output is deterministic: the same input gives the same bytes,
so the committed sample PDFs can be checked against their source text.

Source format (see data/sample/source/*.txt):

    Title: Employee Handbook
    Subtitle: optional line under the title
    Footer: text printed at the bottom of every page

    # Heading
    Paragraph text, wrapped automatically. Blank lines separate paragraphs.
    - A list item

    === PAGE ===
    # Next page heading
"""

from __future__ import annotations

from dataclasses import dataclass, field

PAGE_W, PAGE_H = 612, 792  # US Letter in points
MARGIN_X, MARGIN_TOP, MARGIN_BOTTOM = 72, 72, 72
PAGE_BREAK = "=== PAGE ==="

# Standard Adobe AFM advance widths (1/1000 em) for ASCII 32..126.
_HELVETICA = [
    278, 278, 355, 556, 556, 889, 667, 191, 333, 333, 389, 584, 278, 333, 278, 278,
    556, 556, 556, 556, 556, 556, 556, 556, 556, 556, 278, 278, 584, 584, 584, 556,
    1015, 667, 667, 722, 722, 667, 611, 778, 722, 278, 500, 667, 556, 833, 722, 778,
    667, 778, 722, 667, 611, 722, 667, 944, 667, 667, 611, 278, 278, 278, 469, 556,
    333, 556, 556, 500, 556, 556, 278, 556, 556, 222, 222, 500, 222, 833, 556, 556,
    556, 556, 333, 500, 278, 556, 500, 722, 500, 500, 500, 334, 260, 334, 584,
]
_HELVETICA_BOLD = [
    278, 333, 474, 556, 556, 889, 722, 238, 333, 333, 389, 584, 278, 333, 278, 278,
    556, 556, 556, 556, 556, 556, 556, 556, 556, 556, 333, 333, 584, 584, 584, 611,
    975, 722, 722, 722, 722, 667, 611, 778, 722, 278, 556, 722, 611, 833, 722, 778,
    667, 778, 722, 667, 611, 722, 667, 944, 667, 667, 611, 333, 278, 333, 584, 556,
    333, 556, 611, 556, 611, 556, 333, 611, 611, 278, 278, 556, 278, 889, 611, 611,
    611, 611, 389, 556, 333, 611, 556, 778, 556, 556, 500, 389, 280, 389, 584,
]


def text_width(text: str, size: float, bold: bool = False) -> float:
    table = _HELVETICA_BOLD if bold else _HELVETICA
    total = 0
    for ch in text:
        code = ord(ch)
        total += table[code - 32] if 32 <= code <= 126 else 556
    return total * size / 1000


def wrap(text: str, size: float, max_width: float, bold: bool = False) -> list[str]:
    lines: list[str] = []
    current = ""
    for word in text.split():
        candidate = f"{current} {word}" if current else word
        if current and text_width(candidate, size, bold) > max_width:
            lines.append(current)
            current = word
        else:
            current = candidate
    if current:
        lines.append(current)
    return lines


def _escape(text: str) -> str:
    try:
        text.encode("latin-1")
    except UnicodeEncodeError as exc:
        raise ValueError(f"text must be Latin-1 for the standard fonts: {text!r}") from exc
    return text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")


@dataclass
class Block:
    kind: str  # title, subtitle, heading, para, item
    text: str


@dataclass
class SourceDoc:
    title: str
    subtitle: str = ""
    footer: str = ""
    pages: list[list[Block]] = field(default_factory=list)


def parse_source(raw: str) -> SourceDoc:
    lines = raw.splitlines()
    meta: dict[str, str] = {}
    i = 0
    while i < len(lines) and ":" in lines[i] and lines[i].split(":", 1)[0] in {
        "Title",
        "Subtitle",
        "Footer",
    }:
        key, value = lines[i].split(":", 1)
        meta[key.lower()] = value.strip()
        i += 1
    if "title" not in meta:
        raise ValueError("source must start with a 'Title:' line")
    doc = SourceDoc(meta["title"], meta.get("subtitle", ""), meta.get("footer", ""))
    page: list[Block] = []
    para: list[str] = []

    def flush() -> None:
        if para:
            page.append(Block("para", " ".join(para)))
            para.clear()

    for line in lines[i:]:
        stripped = line.strip()
        if stripped == PAGE_BREAK:
            flush()
            doc.pages.append(page)
            page = []
        elif not stripped:
            flush()
        elif stripped.startswith("# "):
            flush()
            page.append(Block("heading", stripped[2:].strip()))
        elif stripped.startswith("- "):
            flush()
            page.append(Block("item", stripped[2:].strip()))
        else:
            para.append(stripped)
    flush()
    if page:
        doc.pages.append(page)
    if doc.pages:
        doc.pages[0][:0] = [Block("title", doc.title)] + (
            [Block("subtitle", doc.subtitle)] if doc.subtitle else []
        )
    return doc


# (font, size, leading, space before)
_STYLES = {
    "title": ("F2", 18.0, 24.0, 0.0),
    "subtitle": ("F1", 11.0, 15.0, 0.0),
    "heading": ("F2", 12.5, 17.0, 10.0),
    "para": ("F1", 10.5, 14.5, 4.0),
    "item": ("F1", 10.5, 14.5, 1.0),
}


def _page_stream(blocks: list[Block], footer: str) -> bytes:
    ops: list[str] = []
    y = PAGE_H - MARGIN_TOP
    width = PAGE_W - 2 * MARGIN_X
    for block in blocks:
        font, size, leading, before = _STYLES[block.kind]
        bold = font == "F2"
        x = MARGIN_X
        y -= before
        if block.kind == "item":
            # Bullet and first line share one text object so extraction keeps "- text".
            lines = wrap(block.text, size, width - 14.0, bold)
            lines[0] = "- " + lines[0]
        else:
            lines = wrap(block.text, size, width, bold)
        for n, line in enumerate(lines):
            y -= leading
            if y < MARGIN_BOTTOM:
                raise ValueError(f"page overflows: shorten the text near {line!r}")
            indent = 14.0 if block.kind == "item" and n > 0 else 0.0
            ops.append(f"BT /{font} {size:g} Tf {x + indent:g} {y:.2f} Td ({_escape(line)}) Tj ET")
    if footer:
        ops.append(f"BT /F1 9 Tf {MARGIN_X} 40 Td ({_escape(footer)}) Tj ET")
    return ("\n".join(ops) + "\n").encode("latin-1")


def render_pdf(doc: SourceDoc, author: str = "") -> bytes:
    """Return the bytes of a PDF 1.4 file for ``doc``."""
    objects: list[bytes] = []

    def add(body: bytes) -> int:
        objects.append(body)
        return len(objects)

    catalog = add(b"")  # filled once the page tree id is known
    pages_id = add(b"")
    f1 = add(b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica /Encoding /WinAnsiEncoding >>")
    f2 = add(
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold /Encoding /WinAnsiEncoding >>"
    )
    info = add(
        f"<< /Title ({_escape(doc.title)}) /Author ({_escape(author)}) "
        f"/Producer (docqa scripts/pdfwriter.py) >>".encode("latin-1")
    )
    page_ids: list[int] = []
    total = len(doc.pages)
    for number, blocks in enumerate(doc.pages, start=1):
        footer = doc.footer.replace("{page}", str(number)).replace("{pages}", str(total))
        stream = _page_stream(blocks, footer)
        content = add(
            f"<< /Length {len(stream)} >>\nstream\n".encode("latin-1") + stream + b"endstream"
        )
        page_ids.append(
            add(
                f"<< /Type /Page /Parent {pages_id} 0 R /MediaBox [0 0 {PAGE_W} {PAGE_H}] "
                f"/Resources << /Font << /F1 {f1} 0 R /F2 {f2} 0 R >> >> "
                f"/Contents {content} 0 R >>".encode("latin-1")
            )
        )
    kids = " ".join(f"{pid} 0 R" for pid in page_ids)
    objects[catalog - 1] = f"<< /Type /Catalog /Pages {pages_id} 0 R >>".encode("latin-1")
    objects[pages_id - 1] = f"<< /Type /Pages /Kids [{kids}] /Count {total} >>".encode("latin-1")

    out = bytearray(b"%PDF-1.4\n%\xe2\xe3\xcf\xd3\n")
    offsets = []
    for number, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += f"{number} 0 obj\n".encode("latin-1") + body + b"\nendobj\n"
    xref_at = len(out)
    out += f"xref\n0 {len(objects) + 1}\n".encode("latin-1")
    out += b"0000000000 65535 f \n"
    for offset in offsets:
        out += f"{offset:010d} 00000 n \n".encode("latin-1")
    out += (
        f"trailer\n<< /Size {len(objects) + 1} /Root {catalog} 0 R /Info {info} 0 R >>\n"
        f"startxref\n{xref_at}\n%%EOF\n"
    ).encode("latin-1")
    return bytes(out)
