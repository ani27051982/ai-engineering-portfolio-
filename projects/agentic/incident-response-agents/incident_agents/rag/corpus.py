# Author: Animesh Kumar Dubey

"""Loading the runbooks (Markdown, chunked by section) and the history of resolved incidents."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import yaml

from .retrieval import Doc

_H1 = re.compile(r"^# (.+)$", re.MULTILINE)
_META = re.compile(r"^<!--\s*(.*?)\s*-->$", re.MULTILINE)


def chunk_runbook(path: Path) -> list[Doc]:
    """One chunk per '## ' section, each carrying the runbook title and its metadata comment."""
    text = path.read_text(encoding="utf-8")
    title_match = _H1.search(text)
    title = title_match.group(1).strip() if title_match else path.stem
    meta: dict[str, Any] = {"runbook_id": path.stem}
    meta_match = _META.search(text)
    if meta_match:
        for part in meta_match.group(1).split(";"):
            if "=" in part:
                key, value = part.split("=", 1)
                meta[key.strip()] = value.strip()
    sections = re.split(r"^## ", text, flags=re.MULTILINE)
    docs = []
    for i, section in enumerate(sections[1:], start=1):
        heading, _, body = section.partition("\n")
        body = body.strip()
        if not body:
            continue
        docs.append(
            Doc(
                id=f"{path.stem}#{i}",
                title=f"{title}: {heading.strip()}",
                text=body,
                meta={**meta, "section": heading.strip()},
            )
        )
    return docs


def load_runbooks(directory: Path) -> list[Doc]:
    docs: list[Doc] = []
    for path in sorted(directory.glob("*.md")):
        docs.extend(chunk_runbook(path))
    return docs


def load_history(path: Path) -> list[Doc]:
    with path.open(encoding="utf-8") as fh:
        items = yaml.safe_load(fh) or []
    return [history_doc(item) for item in items]


def history_doc(item: dict[str, Any]) -> Doc:
    text = (
        f"Symptoms: {item['symptoms']}\nRoot cause: {item['root_cause']}\n"
        f"Resolution: {item['resolution']}"
    )
    return Doc(
        id=item["id"],
        title=item["title"],
        text=text,
        meta={
            "fault_type": item.get("fault_type"),
            "service": item.get("service"),
            "resolution": item["resolution"],
            "root_cause": item["root_cause"],
        },
    )
