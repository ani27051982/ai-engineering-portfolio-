"""The `memory` transport: coordinator and N workers in one process, talking through MemoryBus.

Same coordinator and worker code as the Kafka transport, with the in-memory bus in place of a broker.
It exists to show and test the distributed path offline; it is not faster than the thread pool.
"""

from __future__ import annotations

import threading
from collections.abc import Mapping
from typing import Any

from ..judge import LLMJudge, StandInJudge
from ..suite import Suite
from .coordinator import Coordinator
from .kafka_client import KafkaSettings, ensure_topics
from .memory import MemoryBus
from .worker import TargetFactory, Worker, WorkerOptions


def memory_settings(env: Mapping[str, str] | None = None) -> KafkaSettings:
    env = dict(env or {})
    env.setdefault("KAFKA_BOOTSTRAP_SERVERS", "memory")
    return KafkaSettings.from_env(env)


def start_workers(bus: MemoryBus, settings: KafkaSettings, n: int, target_factory: TargetFactory,
                  judge: LLMJudge | StandInJudge, options: WorkerOptions | None = None,
                  quiet: bool = True) -> list[tuple[Worker, threading.Thread]]:
    out = []
    for i in range(1, n + 1):
        w = Worker(settings, bus, target_factory, judge, worker_id=f"worker-{i}",
                   options=options or WorkerOptions(poll_timeout_s=0.05, stats_interval_s=3600),
                   log=(lambda line: None) if quiet else None)
        t = threading.Thread(target=w.run, name=f"evalh-worker-{i}", daemon=True)
        t.start()
        out.append((w, t))
    return out


def stop_workers(workers: list[tuple[Worker, threading.Thread]], timeout_s: float = 10.0) -> None:
    for w, _ in workers:
        w.stop_event.set()
    for _, t in workers:
        t.join(timeout_s)


def run_on_memory_bus(suite: Suite, target_name: str, target_factory: TargetFactory,
                      judge: LLMJudge | StandInJudge, *, workers: int = 2, trials: int | None = None,
                      seed: int = 7, timeout_s: float = 600.0,
                      bus: MemoryBus | None = None) -> tuple[dict[str, Any], MemoryBus, KafkaSettings]:
    bus = bus or MemoryBus()
    settings = memory_settings()
    ensure_topics(settings, bus)
    pool = start_workers(bus, settings, workers, target_factory, judge)
    try:
        results = Coordinator(settings, bus, transport="memory").run(
            suite, target_name, trials=trials, seed=seed, timeout_s=timeout_s)
    finally:
        stop_workers(pool)
    return results, bus, settings
