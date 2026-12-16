from __future__ import annotations

from collections.abc import Callable
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from docqa.api import create_app
from docqa.config import Settings
from docqa.embeddings import HashingEmbedder
from docqa.service import DocQA
from docqa.store import Store

ROOT = Path(__file__).resolve().parent.parent
SAMPLE_DIR = ROOT / "data" / "sample"
QUERIES = ROOT / "data" / "eval" / "queries.jsonl"
API_KEY = "test-api-key"


def make_settings(tmp_path: Path, **overrides) -> Settings:
    """Offline settings that ignore any provider keys in the environment."""
    base = Settings(db_path=tmp_path / "docqa.db", llm_provider="stub",
                    embeddings_provider="hashing")
    return replace(base, **overrides)


@pytest.fixture(scope="session")
def sample_qa(tmp_path_factory) -> DocQA:
    """The bundled sample corpus ingested once into a session wide store."""
    tmp = tmp_path_factory.mktemp("sample")
    qa = DocQA(make_settings(tmp), embedder=HashingEmbedder())
    results = qa.ingest_paths([SAMPLE_DIR])
    assert all(r.error is None for r in results)
    return qa


@pytest.fixture
def qa(tmp_path) -> DocQA:
    return DocQA(make_settings(tmp_path))


@pytest.fixture
def make_client(tmp_path) -> Callable[..., TestClient]:
    def _make(api_key: str | None = API_KEY, ingest_sample: bool = False) -> TestClient:
        settings = make_settings(tmp_path, api_key=api_key)
        qa = DocQA(settings, store=Store(settings.db_path))
        if ingest_sample:
            qa.ingest_paths([SAMPLE_DIR])
        return TestClient(create_app(settings, qa))

    return _make
