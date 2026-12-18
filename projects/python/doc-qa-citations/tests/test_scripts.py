# Author: Animesh Kumar Dubey

"""The helper scripts: writing and checking the sample PDFs, the PDF writer's input
checks, and the in-memory Kafka demo."""

import runpy
import shutil
import sys

import pytest

from scripts import kafka_demo
from scripts.build_sample_pdfs import SOURCE_DIR, main as build_main
from scripts.pdfwriter import parse_source, render_pdf


def test_build_writes_pdfs_and_check_reports_stale_ones(tmp_path, capsys):
    source = tmp_path / "source"
    source.mkdir()
    first = sorted(SOURCE_DIR.glob("*.txt"))[0]
    shutil.copy(first, source / first.name)
    out = tmp_path / "out"
    out.mkdir()

    assert build_main(["--check", "--source-dir", str(source), "--out-dir", str(out)]) == 1
    assert f"out of date: {first.stem}.pdf" in capsys.readouterr().err

    assert build_main(["--source-dir", str(source), "--out-dir", str(out)]) == 0
    line = capsys.readouterr().out
    assert line.startswith(f"wrote {out / (first.stem + '.pdf')}") and "pages" in line
    assert build_main(["--check", "--source-dir", str(source), "--out-dir", str(out)]) == 0

    (out / f"{first.stem}.pdf").write_bytes(b"%PDF-1.4 edited")
    assert build_main(["--check", "--source-dir", str(source), "--out-dir", str(out)]) == 1


def test_pdf_writer_rejects_bad_sources():
    with pytest.raises(ValueError, match="must start with a 'Title:' line"):
        parse_source("No title here\n\nText.")
    with pytest.raises(ValueError, match="Latin-1"):
        render_pdf(parse_source("Title: Prices\n\nThe fee is 5 \u20ac per day.\n"))
    long_page = "Title: Long\n\n" + "\n\n".join(f"Paragraph {i} " + "word " * 60 for i in range(40))
    with pytest.raises(ValueError, match="page overflows"):
        render_pdf(parse_source(long_page))


def test_kafka_demo_runs_the_whole_flow_in_memory(capsys):
    kafka_demo.main()
    out = capsys.readouterr().out
    assert "== POST /documents (Kafka mode)\n202" in out
    assert "before the worker: queued" in out
    assert "after the worker: ingested 11 chunks" in out
    assert "== record on docqa.document.uploaded.dlt" in out
    assert "== GET /documents/{id}: failed | IngestError: cannot read PDF" in out
    assert '"questions": 2, "refused": 1' in out


def test_build_script_entry_point(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["build_sample_pdfs", "--check"])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("scripts.build_sample_pdfs", run_name="__main__")
    assert exc.value.code == 0
