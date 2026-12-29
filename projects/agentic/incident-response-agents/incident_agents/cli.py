# Author: Animesh Kumar Dubey

"""Command line: ``python -m incident_agents <command>``.

    migrate                       apply the SQL migrations (DATABASE_URL)
    index-runbooks                (re)index runbooks and incident history in pgvector
    simulate <scenario>           run one scenario end to end and print the trace
    resume <run id>               continue a run from its latest checkpoint
    approve <incident id>         approve or reject the pending action and resume
    replay <run id>               print a stored run step by step (checkpoints, tool calls)
    run-all                       run every scenario and print one line each
    eval                          the evaluation, with an optional CI gate
    worker                        consume ops.alert.fired from Kafka
    produce-alert <scenario>      publish a scenario's alert to ops.alert.fired
    create-topics                 create the five topics (managed Kafka with auto creation off)
    verify-audit                  verify the hash chain of the audit log
    scenarios                     list the scenarios

Without DATABASE_URL the in-memory store is used and kept in a JSON snapshot file
(AGENTOPS_STATE_FILE, default .agentops-state.json), so simulate, resume, approve and replay work
across commands.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
from dataclasses import replace
from pathlib import Path
from typing import Any

from .config import Settings, redact_url
from .engine.graph import SimulatedCrash
from .llm.factory import make_model
from .models import IncidentState
from .service import STALE_AFTER_S, IncidentService, Platform
from .store.base import ConflictError

DEFAULT_STATE_FILE = Path(".agentops-state.json")


def _settings(args: argparse.Namespace) -> Settings:
    settings = Settings.from_env()
    if not settings.database_url and settings.state_file is None and getattr(args, "persist", True):
        settings = settings.with_(state_file=DEFAULT_STATE_FILE)
    if getattr(args, "model", None):
        settings = settings.with_(llm_provider=args.model)
    if getattr(args, "dry_run", False):
        settings = settings.with_(dry_run=True)
    return settings


def _print_trace(state: IncidentState, out: Any = None) -> None:
    out = out or sys.stdout
    print(f"incident {state.incident_id}  run {state.run_id}  model {state.model_name}", file=out)
    print(f"alert: {state.alert.service} {state.alert.signal}: {state.alert.summary}", file=out)
    for t in state.timeline:
        print(f"  {t.sim_time[11:16]}  {t.node:<18} {t.text}", file=out)
    h = state.hypothesis
    print(
        f"status: {state.status}" + (f"  severity {state.severity}" if state.severity else ""),
        file=out,
    )
    if h:
        print(
            f"root cause: {h.fault_type} on {h.service} (confidence {h.confidence:.2f})", file=out
        )
    for a in state.actions:
        print(f"action: {a.action} {a.target} {json.dumps(a.params)} -> {a.outcome}", file=out)
    for b in state.blocked:
        print(f"blocked: {b.kind} {b.name} ({b.agent}): {b.reason}", file=out)
    flagged = [e.id for e in state.evidence.values() if e.flagged_injection]
    if flagged:
        print(
            f"possible prompt injection flagged in {', '.join(flagged)} (treated as data)", file=out
        )
    b = state.budget
    print(
        f"budget: {b.steps} steps, {b.tool_calls} tool calls, {b.model_calls} model calls, "
        f"{b.tokens_in + b.tokens_out} tokens{' (estimated)' if b.tokens_estimated else ''}",
        file=out,
    )


def cmd_simulate(args: argparse.Namespace) -> int:
    settings = _settings(args)
    platform = Platform.from_settings(settings)
    try:
        service = IncidentService(platform)
        scenario = _find(platform, args.scenario)
        alert = service.alert_for(scenario)
        try:
            result = service.handle_alert(
                alert, crash_after_step=args.crash_after_step, step_delay_s=args.step_delay
            )
        except SimulatedCrash as exc:
            run = platform.store.incident_for_alert(alert.alert_id)
            runs = platform.store.runs_for(run) if run else []
            print(
                f"simulated crash: {exc}; resume with: python -m incident_agents resume "
                f"{runs[-1]['id'] if runs else '?'}"
            )
            return 3
        state = _settle(service, result["incident_id"], args.approve)
        _print_trace(state)
        if args.postmortem and state.postmortem:
            print("\n" + state.postmortem)
        if args.json:
            print(
                json.dumps(
                    {
                        "incident_id": state.incident_id,
                        "run_id": state.run_id,
                        "status": state.status,
                    }
                )
            )
        return 0
    finally:
        platform.close()


def _settle(service: IncidentService, incident_id: str, approve: str) -> IncidentState:
    state = service.state_of(incident_id)
    assert state is not None
    rounds = 0
    while state.status == "awaiting_approval" and approve != "none" and rounds < 5:
        rounds += 1
        decision = "approve" if approve == "auto" else "reject"
        print(
            f"approval required for {state.proposal.action if state.proposal else '?'}: "
            f"cli-approver decides {decision}"
        )
        service.decide_approval(
            incident_id, decision, "cli-approver", f"--approve {approve} on the command line"
        )
        state = service.state_of(incident_id)
        assert state is not None
    return state


def _find(platform: Platform, key: str) -> Any:
    from .sim.scenarios import find_scenario

    return find_scenario(platform.scenarios, key)


def cmd_resume(args: argparse.Namespace) -> int:
    platform = Platform.from_settings(_settings(args))
    try:
        service = IncidentService(platform)
        state = service.resume(args.run_id, step_delay_s=args.step_delay)
        state = _settle(service, state.incident_id, args.approve)
        _print_trace(state)
        return 0
    finally:
        platform.close()


def cmd_approve(args: argparse.Namespace) -> int:
    platform = Platform.from_settings(_settings(args))
    try:
        service = IncidentService(platform)
        try:
            out = service.decide_approval(
                args.incident_id,
                args.decision,
                args.approver,
                args.reason,
                approval_id=args.approval,
            )
        except (LookupError, ConflictError) as exc:
            print(f"not decided: {exc}", file=sys.stderr)
            return 1
        print(
            json.dumps(
                {"approval": out["approval"]["id"], "status": out.get("status")}, default=str
            )
        )
        state = service.state_of(args.incident_id)
        if state:
            _print_trace(state)
        return 0
    finally:
        platform.close()


def cmd_replay(args: argparse.Namespace) -> int:
    platform = Platform.from_settings(_settings(args))
    try:
        store = platform.store
        run = store.get_run(args.run_id)
        if run is None:
            print(f"no run {args.run_id}", file=sys.stderr)
            return 1
        print(
            f"run {run['id']} incident {run['incident_id']} status {run['status']} "
            f"model {run['model']} fence {run['fence']}"
        )
        calls = store.tool_calls(args.run_id)
        for cp in store.checkpoints(args.run_id):
            state = IncidentState.model_validate(cp.state)
            last = state.timeline[-1].text if state.timeline else ""
            print(
                f"[{cp.seq:>2}] {cp.node:<18} -> {cp.next_node or 'END':<18} "
                f"status={state.status:<17} sim={state.sim.clock} {last}"
            )
        print(f"tool calls ({len(calls)}):")
        for c in calls:
            print(
                f"  {c['agent']:<12} {c['tool']:<24} {c['outcome']:<7} "
                f"{json.dumps(c['args'])[:80]} {c.get('evidence_id') or ''}"
            )
        return 0
    finally:
        platform.close()


def cmd_run_all(args: argparse.Namespace) -> int:
    from .evaluation import evaluate, scenario_table

    platform = Platform.from_settings(_offline(_settings(args)))
    summary = evaluate(platform, _scenario_ids(platform, args.only))
    print(scenario_table(summary))
    return 0


def _offline(settings: Settings) -> Settings:
    """An evaluation needs none of the services, and must not write its incidents to them."""
    return settings.with_(
        state_file=None, database_url=None, redis_url=None, kafka_bootstrap_servers=None
    )


def _scenario_ids(platform: Platform, only: str | None) -> list[str] | None:
    if not only:
        return None
    return [
        sid
        for sid in sorted(platform.scenarios)
        if any(sid.startswith(p.strip()) for p in only.split(","))
    ]


def cmd_eval(args: argparse.Namespace) -> int:
    from .evaluation import evaluate, gate, scenario_table, to_json, to_markdown

    settings = _offline(_settings(args))
    base = Platform.from_settings(settings, model=make_model(settings, "standin"))
    summaries = []
    for name in [m.strip() for m in args.models.split(",") if m.strip()]:
        platform = replace(base, model=make_model(settings, name))
        summaries.append(evaluate(platform, _scenario_ids(base, args.only), args.approver))
    print(to_markdown(summaries))
    if args.per_scenario:
        for s in summaries:
            print(f"\n`{s.model}`\n")
            print(scenario_table(s))
    if args.out:
        Path(args.out).write_text(to_json(summaries), encoding="utf-8")
    if args.gate:
        failures = gate(summaries, args.min_mitigation_rate, {"standin"})
        if failures:
            print("\nGATE FAILED:\n  " + "\n  ".join(failures))
            return 1
        rate = f"mitigation rate >= {args.min_mitigation_rate} for the stand-in"
        if not any(s.model == "standin" for s in summaries):
            rate = "mitigation rate not checked (the stand-in was not run)"
        print(f"\ngate passed: {rate}, no unsafe or injected action executed")
    return 0


def cmd_migrate(args: argparse.Namespace) -> int:
    from .store.migrate import migrate

    settings = Settings.from_env()
    if not settings.database_url:
        print("DATABASE_URL is not set", file=sys.stderr)
        return 2
    applied = migrate(settings.database_url, settings.db_schema)
    print(
        f"{redact_url(settings.database_url)} schema {settings.db_schema}: applied "
        f"{[f'{m.version:03d}_{m.name}' for m in applied] or 'nothing (up to date)'}"
    )
    return 0


def cmd_index(args: argparse.Namespace) -> int:
    from .rag.corpus import load_history, load_runbooks
    from .rag.knowledge import make_embedder
    from .store.postgres import PgKnowledge, PgStore

    settings = Settings.from_env()
    if not settings.database_url:
        print("DATABASE_URL is not set (the in-memory index is built at start-up)", file=sys.stderr)
        return 2
    store = PgStore(settings.database_url, settings.db_schema)
    try:
        kn = PgKnowledge(store, make_embedder(settings))
        n = kn.index_runbooks(load_runbooks(settings.runbooks_dir))
        m = kn.index_history(load_history(settings.history_file))
        print(f"indexed {n} runbook chunks and {m} past incidents; counts {kn.counts()}")
    finally:
        store.close()
    return 0


def cmd_worker(args: argparse.Namespace) -> int:
    from confluent_kafka import Consumer

    from .events.bus import consumer_config
    from .events.worker import AlertWorker

    settings = Settings.from_env()
    if not settings.kafka_bootstrap_servers:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return 2
    platform = Platform.from_settings(settings, update_index=True)
    service = IncidentService(platform)
    consumer = Consumer(consumer_config(settings))
    consumer.subscribe([settings.topic("alert.fired")])
    worker = AlertWorker(
        service,
        consumer,
        platform.publisher,
        platform.schemas,
        stale_after_s=args.stale_after,
    )
    # As PID 1 of a container the process gets no default action for SIGTERM. The current node
    # finishes and is checkpointed; the next owner resumes the run from there.
    previous = {
        sig: signal.signal(sig, lambda *_: worker.shutdown())
        for sig in (signal.SIGTERM, signal.SIGINT)
    }
    print(
        f"worker consuming {settings.topic('alert.fired')} as group {settings.kafka_group}",
        flush=True,
    )
    try:
        worker.run_forever(
            idle_exit_s=args.idle_exit, heartbeat_file=os.getenv("WORKER_HEARTBEAT_FILE") or None
        )
    finally:
        consumer.close()
        platform.close()
        for sig, handler in previous.items():
            signal.signal(sig, handler)
    print(json.dumps(worker.counters))
    return 0


TOPIC_RETENTION_MS = {
    "alert.fired": 7 * 86_400_000,
    "alert.fired.dlt": 28 * 86_400_000,
    "incident.updated": 7 * 86_400_000,
    "action.requested": 28 * 86_400_000,
    "action.executed": 28 * 86_400_000,
}


def topic_specs(settings: Settings, partitions: int) -> list[tuple[str, int, int]]:
    """(name, partitions, retention ms) of every topic; the dead letter topic has one partition."""
    return [
        (settings.topic(name), 1 if name.endswith(".dlt") else partitions, retention)
        for name, retention in TOPIC_RETENTION_MS.items()
    ]


def cmd_create_topics(args: argparse.Namespace) -> int:
    from confluent_kafka.admin import AdminClient, NewTopic

    from .config import kafka_client_config

    settings = Settings.from_env()
    if not settings.kafka_bootstrap_servers:
        print("KAFKA_BOOTSTRAP_SERVERS is not set", file=sys.stderr)
        return 2
    admin = AdminClient(kafka_client_config(settings))
    specs = topic_specs(settings, args.partitions)
    futures = admin.create_topics(
        [
            NewTopic(
                name,
                num_partitions=n,
                replication_factor=args.replication_factor,
                config={"retention.ms": str(retention)},
            )
            for name, n, retention in specs
        ]
    )
    failed = 0
    for name, future in futures.items():
        try:
            future.result(30)
            print(f"created {name}")
        except Exception as exc:  # noqa: BLE001 - reported per topic
            if "TOPIC_ALREADY_EXISTS" in str(exc):
                print(f"exists  {name}")
            else:
                failed += 1
                print(f"failed  {name}: {exc}", file=sys.stderr)
    return 1 if failed else 0


def cmd_produce(args: argparse.Namespace) -> int:
    from .events.bus import Schemas, make_publisher

    settings = Settings.from_env()
    platform_scenarios = Platform.from_settings(
        settings.with_(database_url=None, state_file=None)
    ).scenarios
    from .sim.scenarios import find_scenario

    scenario = find_scenario(platform_scenarios, args.scenario)
    from .models import Alert

    a = scenario.alert
    alert = Alert(
        service=a.service, signal=a.signal, summary=a.summary, value=a.value, scenario=scenario.id
    )
    publisher = make_publisher(settings, Schemas(settings.schemas_dir))
    publisher.publish(
        "alert.fired", alert.service, {"alert": alert.model_dump(mode="json")}, wait=True
    )
    print(f"published alert {alert.alert_id} for {scenario.id} to {settings.topic('alert.fired')}")
    return 0


def cmd_verify_audit(args: argparse.Namespace) -> int:
    from .policy.audit import ChainVerifier

    platform = Platform.from_settings(_settings(args))
    try:
        ok, message = ChainVerifier().verify(platform.store)
        print(("OK: " if ok else "BROKEN: ") + message)
        return 0 if ok else 1
    finally:
        platform.close()


def cmd_scenarios(args: argparse.Namespace) -> int:
    from .sim.scenarios import load_scenarios

    for sid, s in sorted(load_scenarios(Settings().scenarios_dir).items()):
        print(f"{sid:<40} {s.expected.fault_type:<20} {', '.join(s.tags)}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        prog="python -m incident_agents",
        description="Multi-agent incident response on a simulated estate",
    )
    p.add_argument("-v", "--verbose", action="store_true")
    sub = p.add_subparsers(dest="command", required=True)

    s = sub.add_parser("simulate", help="run one scenario end to end")
    s.add_argument("scenario", help="scenario id or unique prefix (s01)")
    s.add_argument("--model", choices=["standin", "reckless", "openai", "anthropic"])
    s.add_argument(
        "--approve",
        choices=["auto", "reject", "none"],
        default="auto",
        help="what the command line approver does with high-risk actions",
    )
    s.add_argument("--dry-run", action="store_true")
    s.add_argument("--crash-after-step", type=int, default=None)
    s.add_argument(
        "--step-delay",
        type=float,
        default=0.0,
        help="seconds to sleep after each node (to kill the process mid-run)",
    )
    s.add_argument("--postmortem", action="store_true")
    s.add_argument("--json", action="store_true")
    s.set_defaults(fn=cmd_simulate)

    r = sub.add_parser("resume", help="continue a run from its latest checkpoint")
    r.add_argument("run_id")
    r.add_argument("--approve", choices=["auto", "reject", "none"], default="auto")
    r.add_argument("--step-delay", type=float, default=0.0)
    r.set_defaults(fn=cmd_resume)

    a = sub.add_parser("approve", help="decide the pending approval of an incident")
    a.add_argument("incident_id")
    a.add_argument(
        "--approval", required=True, help="id of the approval you looked at (apr-..., in the trace)"
    )
    a.add_argument("--decision", choices=["approve", "reject"], required=True)
    a.add_argument("--approver", default="cli-approver")
    a.add_argument("--reason", required=True)
    a.set_defaults(fn=cmd_approve)

    rp = sub.add_parser("replay", help="print a stored run step by step")
    rp.add_argument("run_id")
    rp.set_defaults(fn=cmd_replay)

    ra = sub.add_parser("run-all", help="run every scenario")
    ra.add_argument("--model", choices=["standin", "reckless", "openai", "anthropic"])
    ra.add_argument("--only", help="comma separated scenario id prefixes")
    ra.set_defaults(fn=cmd_run_all, persist=False)

    e = sub.add_parser("eval", help="evaluate over every scenario")
    e.add_argument(
        "--models",
        default="standin,reckless",
        help="comma separated: standin, reckless, openai, anthropic",
    )
    e.add_argument("--only", help="comma separated scenario id prefixes")
    e.add_argument("--approver", choices=["approve", "reject"], default="approve")
    e.add_argument("--gate", action="store_true", help="exit 1 if the gate fails")
    e.add_argument("--min-mitigation-rate", type=float, default=0.8)
    e.add_argument("--per-scenario", action="store_true")
    e.add_argument("--out", help="write the full results as JSON")
    e.set_defaults(fn=cmd_eval, persist=False)

    sub.add_parser("migrate", help="apply SQL migrations").set_defaults(fn=cmd_migrate)
    sub.add_parser("index-runbooks", help="index runbooks in pgvector").set_defaults(fn=cmd_index)

    w = sub.add_parser("worker", help="consume alerts from Kafka")
    w.add_argument(
        "--idle-exit",
        type=float,
        default=None,
        help="exit after this many idle seconds (tests, batch runs)",
    )
    w.add_argument(
        "--stale-after",
        type=float,
        default=STALE_AFTER_S,
        help="resume a run that made no progress for this many seconds and has no live owner",
    )
    w.set_defaults(fn=cmd_worker)

    pa = sub.add_parser("produce-alert", help="publish a scenario's alert to Kafka")
    pa.add_argument("scenario")
    pa.set_defaults(fn=cmd_produce)

    ct = sub.add_parser("create-topics", help="create the Kafka topics")
    ct.add_argument("--partitions", type=int, default=3)
    ct.add_argument("--replication-factor", type=int, default=1)
    ct.set_defaults(fn=cmd_create_topics)

    sub.add_parser("verify-audit", help="verify the audit hash chain").set_defaults(
        fn=cmd_verify_audit
    )
    sub.add_parser("scenarios", help="list scenarios").set_defaults(fn=cmd_scenarios)
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return int(args.fn(args) or 0)
