# Unit tests of the CLI commands not covered by test_offline_cli: serve (with the demo preload),
# topics, relay --once, alerts evaluate, the stale heartbeat, the evals run with a collector and the
# exit codes for configuration errors and unreachable services; plus the in-process bus and the
# outbox relay loop.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import contextlib
import json
import runpy
import sys
from pathlib import Path

import pytest

from llmobs import cli
from llmobs.bus import InProcessBus, OutboxRelay, heartbeat
from llmobs.cli import main
from llmobs.store.base import OutboxEvent

SERVICE_VARS = (
    "DATABASE_URL",
    "REDIS_URL",
    "KAFKA_BOOTSTRAP_SERVERS",
    "OPENAI_API_KEY",
    "ANTHROPIC_API_KEY",
    "LLMOBS_JUDGE",
    "LLMOBS_HEARTBEAT_FILE",
)


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    for var in SERVICE_VARS:
        monkeypatch.delenv(var, raising=False)


def test_serve_with_demo_preloads_the_day_and_the_offline_runs(monkeypatch):
    import uvicorn

    started = {}

    def fake_run(app, host, port, **kwargs):
        started.update(app=app, host=host, port=port)

    monkeypatch.setattr(uvicorn, "run", fake_run)
    assert main(["serve", "--demo", "--port", "8123"]) == 0
    assert started["host"] == "127.0.0.1" and started["port"] == 8123
    platform = started["app"].state.platform
    assert platform.settings.alerts_schedule is False  # the demo day runs on a simulated clock
    runs = {r["run_id"] for r in platform.store.list_runs()}
    assert runs == {"offline-pro", "offline-lite", "offline-lite-v2"}


def test_serve_without_demo(monkeypatch):
    import uvicorn

    calls = []
    monkeypatch.setattr(uvicorn, "run", lambda app, **kw: calls.append(kw))
    assert main(["serve", "--host", "0.0.0.0"]) == 0
    assert calls[0]["host"] == "0.0.0.0" and calls[0]["port"] == 8000


def test_topics_creates_checks_and_reports_missing(monkeypatch, capsys):
    import llmobs.bus as bus

    calls = []

    def fake_ensure(bootstrap, prefix, client_conf, replication, create):
        calls.append((bootstrap, prefix, replication, create))
        if not create:
            raise LookupError("missing topics: llmobs-py.spans.v1")
        return ["llmobs-py.spans.v1"]

    monkeypatch.setattr(bus, "ensure_topics", fake_ensure)
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9092")
    monkeypatch.setenv("LLMOBS_KAFKA_REPLICATION", "3")
    assert main(["topics"]) == 0
    assert json.loads(capsys.readouterr().out) == {"created": ["llmobs-py.spans.v1"]}
    monkeypatch.setenv("LLMOBS_KAFKA_CREATE_TOPICS", "false")
    assert main(["topics"]) == 3
    assert "missing topics" in capsys.readouterr().err
    assert calls == [("broker:9092", "llmobs-py", 3, True), ("broker:9092", "llmobs-py", 3, False)]


def test_relay_once_publishes_nothing_on_an_empty_outbox(capsys):
    assert main(["relay", "--once"]) == 0
    assert json.loads(capsys.readouterr().out) == {"published": 0}


def test_alerts_evaluate_prints_the_transitions(capsys):
    assert main(["alerts", "evaluate", "--at", "2026-12-01T12:00:00Z"]) == 0
    body = json.loads(capsys.readouterr().out)
    assert body["evaluated_at"].startswith("2026-12-01T12:00:00") and body["transitions"] == []
    assert main(["alerts", "evaluate"]) == 0


def test_healthcheck_fails_on_a_stale_heartbeat(tmp_path: Path, monkeypatch, capsys):
    import os

    beat = tmp_path / "beat"
    monkeypatch.setenv("LLMOBS_HEARTBEAT_FILE", str(beat))
    heartbeat()
    os.utime(beat, (beat.stat().st_atime, beat.stat().st_mtime - 600))
    assert main(["healthcheck", "--max-age", "60"]) == 1
    assert "s old (max 60.0 s)" in capsys.readouterr().err


def test_configuration_errors_and_unreachable_services_have_exit_codes(monkeypatch, capsys):
    from llmobs.config import ConfigError

    def bad_config(args, settings):
        raise ConfigError("prices.yaml: model standin-pro has no price")

    def unreachable(args, settings):
        raise ConnectionError("connection refused")

    monkeypatch.setattr(cli, "cmd_sdk_fixture", bad_config)
    assert main(["sdk-fixture"]) == 2
    assert "configuration error: prices.yaml" in capsys.readouterr().err
    monkeypatch.setattr(cli, "cmd_sdk_fixture", unreachable)
    assert main(["sdk-fixture"]) == 3


def test_evals_run_posts_the_report_to_a_collector(tmp_path: Path, monkeypatch):
    import httpx

    posted = []

    class Response:
        def raise_for_status(self):
            return None

    monkeypatch.setattr(httpx, "post", lambda url, json, headers, timeout: posted.append((url, headers)) or Response())

    sent = []

    class FakeTransport:
        def __init__(self, url, api_key):
            self.url, self.api_key = url, api_key

        def send(self, payload):
            sent.append(payload)
            return {"accepted": 1}

    import llmobs.sdk.exporter as exporter

    monkeypatch.setattr(exporter, "HttpTransport", FakeTransport)
    out = tmp_path / "pro.json"
    code = main(
        ["evals", "run", "--variant", "pro", "--collector", "http://collector:8000/", "--api-key", "k", "--out", str(out)]
    )
    assert code == 0
    assert posted == [("http://collector:8000/v1/offline/runs", {"X-API-Key": "k"})]
    assert json.loads(out.read_text())["run_id"] == "offline-pro"
    assert sent  # the spans went to the collector too


def test_module_entry_point(monkeypatch, tmp_path: Path):
    out = tmp_path / "fixture.json"
    monkeypatch.setattr(sys, "argv", ["llmobs", "sdk-fixture", "--out", str(out)])
    with pytest.raises(SystemExit) as exc:
        runpy.run_module("llmobs", run_name="__main__")
    assert exc.value.code == 0 and out.exists()


# ---------------------------------------------------------------- bus and relay


def event(i: int, topic: str = "spans.v1") -> OutboxEvent:
    return OutboxEvent(topic=topic, key=f"k{i}", payload={"n": i}, id=i)


def test_in_process_bus_retries_then_dead_letters():
    sleeps: list[float] = []
    bus = InProcessBus(sleep=sleeps.append)
    seen: list[int] = []
    attempts = {"n": 0}

    def flaky(payload):
        attempts["n"] += 1
        if attempts["n"] < 2:
            raise RuntimeError("transient")
        seen.append(payload["n"])

    def broken(payload):
        raise ValueError("always")

    bus.subscribe("spans.v1", flaky)
    bus.subscribe("spans.v1", broken)
    bus.keep_published = 2
    for i in range(3):
        assert bus.publish(event(i)) is True
    assert seen == [0, 1, 2]
    assert len(bus.published["spans.v1"]) == 2
    assert [d["attempts"] for d in bus.dead_letters] == [3, 3, 3]
    assert sleeps[:3] == [0.05, 0.05, 0.1]
    bus.flush()
    bus.close()


def test_outbox_relay_loop_keeps_going_after_a_failed_pass(platform, tmp_path: Path, monkeypatch):
    import time

    monkeypatch.setenv("LLMOBS_HEARTBEAT_FILE", str(tmp_path / "hb" / "beat"))

    class FlakyPublisher:
        def __init__(self):
            self.flushes = 0

        def publish(self, e):
            pass

        def flush(self, timeout=10.0):
            self.flushes += 1
            if self.flushes == 1:
                raise RuntimeError("broker down")

    class Store:
        def __init__(self):
            self.pending = [event(1), event(2)]
            self.marked: list[int] = []

        def outbox_batch(self, n):
            return list(self.pending)

        def outbox_mark_published(self, ids):
            self.marked.extend(ids)
            self.pending = []

        def outbox_pending(self):
            return len(self.pending)

        def relay_lock(self):
            return contextlib.nullcontext(True)

    store, publisher = Store(), FlakyPublisher()
    relay = OutboxRelay(store, publisher)
    relay.start(interval_s=0.01)
    deadline = time.monotonic() + 3
    while not store.marked and time.monotonic() < deadline:
        time.sleep(0.01)
    relay.stop()
    assert store.marked == [1, 2] and publisher.flushes >= 2
    assert (tmp_path / "hb" / "beat").exists()
