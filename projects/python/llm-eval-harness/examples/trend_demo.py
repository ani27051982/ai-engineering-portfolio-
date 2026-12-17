# Author: Animesh Kumar Dubey

"""Run history without a broker: three runs of the demo suite over the in-memory bus (good agent,
regressed agent, good agent again), each publishing run.completed, then the trend read back.

    python examples/trend_demo.py                   # the trend table
    python examples/trend_demo.py --show-messages   # also one message of each type, as produced

Uses the same coordinator, worker, publisher and trend reader as the Kafka transport.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from evalh import gate  # noqa: E402
from evalh.distributed import messages as m  # noqa: E402
from evalh.distributed.cluster import run_on_memory_bus  # noqa: E402
from evalh.distributed.coordinator import publish_run_completed  # noqa: E402
from evalh.distributed.memory import MemoryBus  # noqa: E402
from evalh.distributed.trend import format_trend, read_runs  # noqa: E402
from evalh.distributed.worker import target_factory_from_env  # noqa: E402
from evalh.suite import load_suite  # noqa: E402
from evalh.wiring import build_judge  # noqa: E402

ENV = {"LLM_PROVIDER": "stub"}


def show(record, msg_type: str, trim_messages: bool = False) -> None:
    body = json.loads(record.value())
    if trim_messages and "outcome" in body:
        body["outcome"]["trace"]["messages"] = f"[{len(body['outcome']['trace']['messages'])} messages]"
    m.validate(msg_type, json.loads(record.value()))
    print(f"--- {msg_type}  topic={record.topic()} partition={record.partition()} offset={record.offset()} "
          f"key={record.key().decode()}")
    print("headers: " + ", ".join(f"{k}={v.decode()}" for k, v in record.headers()))
    print(json.dumps(body, indent=2))


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--show-messages", action="store_true")
    args = ap.parse_args()
    suite = load_suite(ROOT / "suites" / "support_agent.yaml")
    baseline = json.loads((ROOT / "baselines" / "support_agent.json").read_text())
    bus = MemoryBus()
    settings = None
    for target, sha in (("demo", "1111111"), ("demo-regressed", "2222222"), ("demo", "3333333")):
        results, bus, settings = run_on_memory_bus(suite, target, target_factory_from_env(ENV), build_judge(ENV),
                                                   workers=2, bus=bus)
        verdict = gate.compare(results, baseline, gate.GateThresholds())
        publish_run_completed(settings, bus, results, transport="memory", gate_passed=verdict.passed,
                              gate_failures=verdict.failures, baseline="baselines/support_agent.json", git_sha=sha)
    print(format_trend(suite.suite, read_runs(settings, bus, suite.suite), settings.runs_topic))
    if args.show_messages:
        req = next(r for r in bus.records(settings.trials_topic) if json.loads(r.value())["case_id"] == "refund-eligible")
        trial_id = json.loads(req.value())["trial_id"]
        done = next(r for r in bus.records(settings.results_topic) if json.loads(r.value())["trial_id"] == trial_id)
        print()
        show(req, m.TRIAL_REQUESTED)
        show(done, m.TRIAL_COMPLETED, trim_messages=True)
        show(bus.records(settings.runs_topic)[1], m.RUN_COMPLETED)


if __name__ == "__main__":
    main()
