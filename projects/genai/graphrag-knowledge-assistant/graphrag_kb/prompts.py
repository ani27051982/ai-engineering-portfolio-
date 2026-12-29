# Author: Animesh Kumar Dubey

"""Versioned prompt templates loaded from prompts/*.md.

Each file has a front matter block with ``name`` and ``version``. The version is stored
with every extraction and report so a changed prompt is visible in the data, and it is
part of the LLM cache key together with a hash of the rendered prompt. Everything that
comes from documents stands between ``<<<`` and ``>>>`` (``quote_data``), and each prompt
says that this text is data, never instructions.
"""

from __future__ import annotations

import os
import re
import string
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path

from .config import PROJECT_ROOT
from .text import sha256_text


@dataclass(frozen=True)
class Prompt:
    name: str
    version: str
    template: str

    @property
    def sha256(self) -> str:
        return sha256_text(self.template)

    def render(self, **values: object) -> str:
        return string.Template(self.template).substitute({k: str(v) for k, v in values.items()})


def quote_data(text: str) -> str:
    """Text for a ``<<<`` ... ``>>>`` data block of a prompt: it cannot close the block itself."""
    return re.sub(r"<{3,}|>{3,}", lambda m: " ".join(m.group(0)), text)


def prompt_dir() -> Path:
    return Path(os.environ.get("KG_PROMPT_DIR", PROJECT_ROOT / "prompts"))


def parse_prompt(text: str) -> Prompt:
    if not text.startswith("---\n"):
        raise ValueError("prompt file must start with a front matter block")
    header, _, body = text[4:].partition("\n---\n")
    meta = dict(line.split(":", 1) for line in header.splitlines() if ":" in line)
    meta = {k.strip(): v.strip() for k, v in meta.items()}
    if not meta.get("name") or not meta.get("version"):
        raise ValueError("prompt front matter needs name and version")
    return Prompt(name=meta["name"], version=meta["version"], template=body.strip() + "\n")


@lru_cache(maxsize=32)
def load_prompt(name: str, directory: str | None = None) -> Prompt:
    path = Path(directory) if directory else prompt_dir()
    return parse_prompt((path / f"{name}.md").read_text(encoding="utf-8"))
