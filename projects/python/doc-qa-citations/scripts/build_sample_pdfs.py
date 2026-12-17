# Author: Animesh Kumar Dubey

"""Regenerate the sample PDFs in data/sample/ from data/sample/source/*.txt.

    python -m scripts.build_sample_pdfs            # write the PDFs
    python -m scripts.build_sample_pdfs --check    # exit 1 if a committed PDF is out of date
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from scripts.pdfwriter import parse_source, render_pdf

ROOT = Path(__file__).resolve().parent.parent
SOURCE_DIR = ROOT / "data" / "sample" / "source"
OUT_DIR = ROOT / "data" / "sample"
AUTHOR = "Larkspur Field Instruments (fictional)"


def build(source: Path) -> bytes:
    return render_pdf(parse_source(source.read_text(encoding="utf-8")), author=AUTHOR)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--check", action="store_true", help="compare instead of writing")
    parser.add_argument("--source-dir", type=Path, default=SOURCE_DIR)
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    args = parser.parse_args(argv)

    stale = []
    for source in sorted(args.source_dir.glob("*.txt")):
        target = args.out_dir / f"{source.stem}.pdf"
        data = build(source)
        if args.check:
            if not target.exists() or target.read_bytes() != data:
                stale.append(target.name)
            continue
        target.write_bytes(data)
        pages = parse_source(source.read_text(encoding="utf-8")).pages
        print(f"wrote {target.relative_to(ROOT) if target.is_relative_to(ROOT) else target} "
              f"({len(pages)} pages, {len(data):,} bytes)")
    if stale:
        print("out of date: " + ", ".join(stale), file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
