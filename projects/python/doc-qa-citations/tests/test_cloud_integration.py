# Author: Animesh Kumar Dubey

"""Managed service settings against the local services.

    DATABASE_URL=postgresql://portfolio:portfolio@localhost:5432/docqa \\
    KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python -m pytest tests/test_cloud_integration.py

sslmode in DATABASE_URL reaches libpq (the local server has TLS off, so sslmode=require
either connects over TLS or fails with an SSL error), and `python -m docqa topics` creates
the topics, then with KAFKA_CREATE_TOPICS=false only checks them. Own topics, removed
afterwards.
"""

import os
import uuid

import psycopg
import pytest

from docqa.cli import main
from tests.conftest import DATABASE_URL

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS")


def _states(capsys, state: str) -> int:
    return sum(line.startswith(state) for line in capsys.readouterr().out.splitlines())


def _with_sslmode(url: str, mode: str) -> str:
    return f"{url}{'&' if '?' in url else '?'}sslmode={mode}"


@pytest.mark.postgres
@pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not set")
def test_sslmode_disable_connects_without_tls():
    with psycopg.connect(_with_sslmode(DATABASE_URL, "disable")) as conn:
        assert conn.pgconn.ssl_in_use is False
        assert conn.execute("SELECT 1").fetchone() == (1,)


@pytest.mark.postgres
@pytest.mark.skipif(not DATABASE_URL, reason="DATABASE_URL is not set")
def test_sslmode_require_uses_tls_or_refuses():
    try:
        with psycopg.connect(_with_sslmode(DATABASE_URL, "require"), connect_timeout=5) as conn:
            assert conn.pgconn.ssl_in_use is True
    except psycopg.OperationalError as exc:
        assert "SSL" in str(exc)


@pytest.mark.kafka
@pytest.mark.skipif(not BOOTSTRAP, reason="KAFKA_BOOTSTRAP_SERVERS is not set")
def test_topics_command_creates_then_checks(monkeypatch, capsys):
    pytest.importorskip("confluent_kafka")
    from confluent_kafka.admin import AdminClient

    run = uuid.uuid4().hex[:10]
    names = {"KAFKA_TOPIC_UPLOADED": f"it-{run}.document.uploaded",
             "KAFKA_TOPIC_INGESTED": f"it-{run}.document.ingested",
             "KAFKA_TOPIC_DLT": f"it-{run}.document.uploaded.dlt",
             "KAFKA_TOPIC_QUESTIONS": f"it-{run}.question.answered"}
    for name, value in names.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    monkeypatch.setenv("KAFKA_REPLICATION_FACTOR", "1")
    admin = AdminClient({"bootstrap.servers": BOOTSTRAP, "socket.timeout.ms": 10000})
    try:
        monkeypatch.setenv("KAFKA_CREATE_TOPICS", "false")
        assert main(["topics"]) == 1  # nothing created yet
        assert _states(capsys, "missing") == 4

        monkeypatch.setenv("KAFKA_CREATE_TOPICS", "true")
        assert main(["topics"]) == 0
        assert _states(capsys, "created") == 4
        assert main(["topics"]) == 0  # idempotent
        assert _states(capsys, "exists") == 4

        monkeypatch.setenv("KAFKA_CREATE_TOPICS", "false")
        assert main(["topics"]) == 0
        assert _states(capsys, "exists") == 4
        metadata = admin.list_topics(timeout=10).topics
        assert len(metadata[names["KAFKA_TOPIC_UPLOADED"]].partitions) == 3
        assert len(metadata[names["KAFKA_TOPIC_DLT"]].partitions) == 1
    finally:
        for future in admin.delete_topics(list(names.values()), operation_timeout=30).values():
            try:
                future.result(timeout=30)
            except Exception:  # noqa: BLE001 - topic was never created
                pass
