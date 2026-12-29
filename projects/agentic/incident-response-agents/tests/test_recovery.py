# Tests for the core promise: an alert is never lost, an approved action runs at most once and
# always reaches the audit log and Kafka, and a run can be continued after a stop at any point.
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import copy
import threading
import time
from dataclasses import replace
from datetime import datetime, timedelta

import pytest

from incident_agents.agents import nodes
from incident_agents.agents.nodes import triage
from incident_agents.coord.coordination import IncidentLock, LockBusy, MemoryCoordinator
from incident_agents.engine.graph import LockLost, RunStopped, SimulatedCrash
from incident_agents.llm.base import LLMError
from incident_agents.llm.standin import StandInModel
from incident_agents.models import Alert
from incident_agents.service import IncidentService
from incident_agents.store.base import ConflictError, MemoryStore

from .conftest import DATABASE_URL, ScriptedModel, drop_schema, new_schema
from .crash_points import Watched, check_every_crash_point, run_with_crash_at

S05 = "s05-memory-leak-recommendations"
S11 = "s11-upstream-payment-provider"


@pytest.mark.parametrize("scenario,approvals", [(S05, 0), (S11, 1)])
@pytest.mark.parametrize("backend", ["memory", "file"])
def test_a_stop_at_any_write_loses_nothing(
    make_platform, monkeypatch, tmp_path, backend, scenario, approvals
):
    runs = 0

    def make_run(at, when):
        nonlocal runs
        runs += 1
        platform = make_platform()
        path = tmp_path / f"state-{runs}.json"

        def open_store():  # a new process sees what is on disk, or the same database
            return MemoryStore(path) if backend == "file" else platform.store

        return run_with_crash_at(platform, open_store, scenario, at, when, monkeypatch)

    points = check_every_crash_point(make_run, approvals)
    assert {"before create_incident", "after begin_action", "before finish_action"} <= set(points)
    if approvals:
        assert {"after create_approval", "after decide_approval"} <= set(points)


@pytest.mark.postgres
def test_a_stop_at_any_write_loses_nothing_on_postgres(make_platform, monkeypatch):
    if not DATABASE_URL:
        pytest.skip("DATABASE_URL is not set")
    from incident_agents.store.migrate import migrate
    from incident_agents.store.postgres import PgStore

    def make_run(at, when):
        schema = new_schema()
        migrate(DATABASE_URL, schema)
        store = PgStore(DATABASE_URL, schema, pool_max=2)
        try:
            return run_with_crash_at(make_platform(), lambda: store, S11, at, when, monkeypatch)
        finally:
            store.close()
            drop_schema(schema)

    points = check_every_crash_point(make_run, 1)
    assert {"after create_approval", "after decide_approval", "after begin_action"} <= set(points)


# one stop at a time ---------------------------------------------------------------------------


@pytest.fixture(params=["memory", pytest.param("postgres", marks=pytest.mark.postgres)])
def platform_on(request, make_platform):
    """``make_platform`` on the in-memory store, and on Postgres when it is there."""
    if request.param == "memory":
        return make_platform
    store = request.getfixturevalue("pg_store")
    return lambda *a, **kw: replace(make_platform(*a, **kw), store=store)


def _alert(service: IncidentService, scenario: str):
    return service.alert_for(service.p.scenarios[scenario])


def _related_alert(scenario: str = S11) -> Alert:
    return Alert(
        service="api-gateway", signal="error_rate", summary="gateway 5xx", scenario=scenario
    )


def _waiting(service: IncidentService, scenario: str = S11):
    """A run that waits for a human: (incident id, pending approval)."""
    incident = service.handle_alert(_alert(service, scenario))["incident_id"]
    return incident, service.p.store.pending_approval(incident)


def test_a_worker_that_dies_before_the_first_node_loses_no_alert(platform_on):
    platform = platform_on()
    opened = IncidentService(platform).handle_alert(
        _alert(IncidentService(platform), S05), run=False
    )
    recovered = IncidentService(platform).recover_stale_runs(-1)
    assert recovered == [f"{opened['run_id']}:mitigated"]


def _incident_without_run(service: IncidentService) -> None:
    alert = _alert(service, S05)
    service.p.store.create_incident(
        {
            "id": "inc-old",
            "fingerprint": alert.fingerprint,
            "scenario": alert.scenario,
            "service": alert.service,
            "signal": alert.signal,
            "title": alert.summary,
            "status": "running",
        },
        alert.model_dump(mode="json"),
    )


def test_an_incident_of_the_previous_version_without_a_run_gets_one(platform_on):
    service = IncidentService(platform_on())
    _incident_without_run(service)
    assert [r.split(":")[1] for r in service.recover_stale_runs(-1)] == ["mitigated"]


def test_two_workers_that_start_together_give_an_old_incident_one_run(platform_on, monkeypatch):
    platform = platform_on()
    services = [IncidentService(platform) for _ in range(2)]
    _incident_without_run(services[0])
    both_saw_it = threading.Barrier(2)
    real = platform.store.incidents_without_run

    def look(older_than_s):
        rows = real(older_than_s)
        both_saw_it.wait(10)
        return rows

    monkeypatch.setattr(platform.store, "incidents_without_run", look)
    threads = [threading.Thread(target=s.recover_stale_runs, args=(-1,)) for s in services]
    for t in threads:
        t.start()
    for t in threads:
        t.join(60)
    monkeypatch.undo()
    services[0].recover_stale_runs(-1)
    assert len(platform.store.runs_for("inc-old")) == 1
    assert len([e for e in platform.store.audit_entries() if e["kind"] == "action"]) == 1


def test_a_decision_is_acted_on_although_the_api_died_right_after_it(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    incident, approval = _waiting(service)
    assert service.recover_stale_runs(-1) == []  # nobody decided yet
    service.decide_approval(
        incident, "approve", "alice", "agreed", approval_id=approval["id"], resume=False
    )
    assert platform.store.stale_runs(3600) == []  # just decided: the API is about to resume it
    recovered = IncidentService(platform).recover_stale_runs(-1)
    assert [r.split(":")[1] for r in recovered] == ["mitigated"]


def test_a_decision_lands_only_on_the_approval_it_names(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    incident, seen = _waiting(service)
    service.decide_approval(incident, "reject", "bob", "no", approval_id=seen["id"], resume=False)
    platform.store.create_approval(
        {**{k: seen[k] for k in ("incident_id", "run_id", "risk")}, "id": "apr-second"}
        | {"action": {"action": "rollback_deploy", "target": "payments", "params": {}}}
    )
    with pytest.raises(ConflictError, match="already rejected"):
        service.decide_approval(incident, "approve", "alice", "yes", approval_id=seen["id"])
    with pytest.raises(LookupError):
        service.decide_approval("inc-other", "approve", "alice", "yes", approval_id="apr-second")
    assert platform.store.pending_approval(incident)["id"] == "apr-second"


def test_only_the_approved_action_is_executed(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    _, approval = _waiting(service)
    with pytest.raises(SimulatedCrash):  # stop between the approval and the action
        platform.store.decide_approval(approval["id"], "approved", "alice", "agreed")
        service.resume(approval["run_id"], crash_after_step=7)
    checkpoint = platform.store.latest_checkpoint(approval["run_id"])
    assert checkpoint.next_node == "execute"
    changed = copy.deepcopy(checkpoint.state)
    changed["proposal"] = {**changed["proposal"], "action": "rollback_deploy", "params": {}}
    platform.store.save_checkpoint(
        approval["run_id"], checkpoint.seq + 1, "await_approval", changed, "execute", None, STEP
    )
    final = service.resume(approval["run_id"])
    assert final.status == "escalated" and final.actions == []
    assert "different action" in final.escalation_reason


STEP = {
    "node": "await_approval",
    "duration_ms": 1.0,
    "status": "running",
    "next_node": "execute",
    "interrupted": None,
}


def test_losing_the_memory_of_redis_does_not_strand_a_run(platform_on):
    """The fence counter starts again at 1, below what the run has already seen."""
    platform = platform_on()
    service = IncidentService(platform)
    incident, approval = _waiting(service)
    for _ in range(3):
        service.resume(approval["run_id"])  # each one takes a larger token
    fresh = IncidentService(replace(platform, coord=MemoryCoordinator()))
    out = fresh.decide_approval(incident, "approve", "alice", "agreed")
    assert out["status"] == "mitigated"


def test_two_related_alerts_at_once_do_not_close_each_other(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    first = service.handle_alert(_alert(service, S11), run=False)["state"]
    second = service.handle_alert(_related_alert(), run=False)["state"]
    ctx = service.context(platform.scenarios[S11])
    statuses = [triage(s.model_copy(deep=True), ctx).status for s in (first, second)]
    assert statuses == ["running", "duplicate"]


def test_events_the_broker_did_not_take_are_sent_later(platform_on):
    platform = platform_on()
    bus = platform.publisher

    class Down(Watched):
        def __getattr__(self, name):
            if name == "publish":
                raise RuntimeError("Kafka did not acknowledge")
            return super().__getattr__(name)

    offline = replace(platform, publisher=Down(bus, None, ()))
    service = IncidentService(offline)
    incident, approval = _waiting(service)
    out = service.decide_approval(
        incident, "approve", "alice", "agreed", approval_id=approval["id"]
    )
    assert out["status"] == "mitigated"  # a broker outage does not stop the run
    assert service.announce_outstanding(-1) == 0
    assert bus.values("action.executed") == [] == bus.values("action.requested")
    assert IncidentService(platform).announce_outstanding(-1) == 2
    assert IncidentService(platform).announce_outstanding(-1) == 0
    (requested,) = bus.values("action.requested")
    (executed,) = bus.values("action.executed")
    assert requested["approval_id"] == approval["id"] and executed["outcome"] == "executed"


def test_an_action_without_an_outcome_is_not_run_again(platform_on, monkeypatch):
    platform = platform_on()
    service = IncidentService(platform)
    real = platform.store.finish_action

    def crash(*args):
        raise SimulatedCrash("killed while the action was running")

    monkeypatch.setattr(platform.store, "finish_action", crash)
    with pytest.raises(SimulatedCrash):
        service.handle_alert(_alert(service, S05))
    monkeypatch.setattr(platform.store, "finish_action", real)
    (run,) = platform.store.stale_runs(-1)
    final = IncidentService(platform).resume(run["id"])
    assert final.status == "escalated" and final.actions[0].outcome == "failed"
    assert "outcome not known" in final.escalation_reason
    (entry,) = [e for e in platform.store.audit_entries() if e["kind"] == "action"]
    assert entry["outcome"] == "failed" and "outcome not known" in entry["reason"]
    assert len(platform.publisher.values("action.executed")) == 1


def test_the_loser_of_a_race_for_an_action_reports_nothing(platform_on, monkeypatch):
    """Two workers in ``execute``: the first lost its lock while it acted, the second settled."""
    platform = platform_on()
    slow, fast = IncidentService(platform), IncidentService(platform)
    seen = {}
    real = platform.store.finish_action

    def overtaken(key, *args):
        if not seen:
            seen["once"] = True
            platform.coord._locks.clear()  # the lock of the slow worker is gone
            seen["final"] = fast.resume(key.split(":")[0])
        return real(key, *args)

    monkeypatch.setattr(platform.store, "finish_action", overtaken)
    with pytest.raises(LockLost):
        slow.handle_alert(_alert(slow, S05))
    assert seen["final"].status == "escalated"
    assert len([e for e in platform.store.audit_entries() if e["kind"] == "action"]) == 1
    assert len(platform.publisher.values("action.executed")) == 1


# locks, stops, failures -----------------------------------------------------------------------


def _stopped_before_execute(service: IncidentService):
    with pytest.raises(SimulatedCrash):
        service.handle_alert(_alert(service, S05), crash_after_step=5)
    (run,) = service.p.store.stale_runs(-1)
    return run


@pytest.mark.parametrize("event,error", [("cancel", LockLost), ("stop", RunStopped)])
def test_no_action_without_the_lock_or_during_shutdown(make_platform, event, error):
    service = IncidentService(make_platform())
    run = _stopped_before_execute(service)
    ctx = service.context(service.p.scenarios[S05])
    getattr(ctx, event).set()
    with pytest.raises(error):
        service.runner.resume(run["id"], ctx, fence=9)
    assert service.p.store.actions == {}
    assert service.p.store.get_run(run["id"])["last_seq"] == 5  # left for the next owner
    assert IncidentService(service.p).resume(run["id"]).status == "mitigated"


class SlowModel(StandInModel):
    def complete(self, *args, **kw):
        time.sleep(0.05)
        return super().complete(*args, **kw)


def test_one_failed_renewal_does_not_end_a_healthy_run(make_platform):
    class Hiccup(MemoryCoordinator):
        failures = 1

        def extend(self, *args):
            if self.failures:
                self.failures -= 1
                raise TimeoutError("redis")
            return super().extend(*args)

    coord = Hiccup()
    service = IncidentService(
        replace(make_platform(model=SlowModel(), lock_ttl_ms=300), coord=coord)
    )
    result = service.handle_alert(_alert(service, S05))
    assert result["status"] == "mitigated" and coord.failures == 0


def test_a_lock_is_lost_when_its_ttl_is_over_or_its_owner_hangs():
    class Gone(MemoryCoordinator):
        def extend(self, *args):
            raise TimeoutError("redis")

    with IncidentLock(Gone(), "inc-1", "a", 200) as lock:
        assert not lock.lost.is_set()
        time.sleep(0.25)
        assert lock.lost.is_set()
    # the owner makes no progress: the renewals end and the lock goes to somebody else
    coord = MemoryCoordinator()
    with IncidentLock(coord, "inc-1", "a", 200, max_idle_s=0.1) as lock:
        assert lock.lost.wait(2)
        time.sleep(0.25)
        assert coord.acquire("inc-1", "b", 1000) is not None


@pytest.mark.parametrize("scenario", [S05, S11])
def test_a_provider_that_is_down_escalates_the_incident(make_platform, scenario):
    class Down(StandInModel):
        def complete(self, *args, **kw):
            raise LLMError("anthropic: HTTP 500")

    service = IncidentService(make_platform(model=Down()))
    result = service.handle_alert(_alert(service, scenario))
    state = service.state_of(result["incident_id"])
    assert state.status == "escalated" and state.severity
    assert "HTTP 500" in state.escalation_reason and "## Summary" in state.postmortem


def test_a_node_that_fails_hands_the_incident_to_a_human(platform_on):
    service = IncidentService(platform_on())
    service.runner.graph.nodes["verify_hypothesis"] = lambda state, ctx: {}["bug"]
    result = service.handle_alert(_alert(service, S05))
    state = service.state_of(result["incident_id"])
    assert state.status == "escalated"
    assert "internal error in verify_hypothesis: KeyError" in state.escalation_reason
    assert service.recover_stale_runs(-1) == []


def test_an_outage_during_a_run_leaves_it_for_recovery(make_platform, monkeypatch):
    platform = make_platform()
    service = IncidentService(platform)
    monkeypatch.setattr(
        platform.coord, "scratch_read", lambda run: (_ for _ in ()).throw(ConnectionError("redis"))
    )
    with pytest.raises(ConnectionError):
        service.handle_alert(_alert(service, S05))
    assert service.recover(-1) == []  # still down; the worker goes on
    monkeypatch.undo()
    assert [r.split(":")[1] for r in service.recover(-1)] == ["mitigated"]


def test_a_run_that_keeps_failing_is_not_tried_in_a_hot_loop(make_platform, monkeypatch):
    service = IncidentService(make_platform())
    calls = []

    def broken(state, ctx):
        calls.append(1)
        raise KeyError("bug")

    service.runner.graph.nodes["communicate"] = broken  # nowhere left to escalate to
    with pytest.raises(KeyError):
        service.handle_alert(_alert(service, S05))
    assert service.recover_stale_runs(-1) == [] and service.recover_stale_runs(-1) == []
    assert len(calls) == 2  # the run itself and one round of recovery


def test_text_the_database_cannot_store_does_not_stop_a_run(platform_on):
    """A model can write NUL characters and half surrogate pairs into its JSON."""
    answer = '{"severity": "SEV2", "category": "a\\u0000b", "rationale": "x\\ud800y"}'
    service = IncidentService(platform_on(model=ScriptedModel({"triage": [answer]})))
    result = service.handle_alert(_alert(service, S05))
    assert result["status"] == "mitigated"
    assert service.state_of(result["incident_id"]).category == "a\ufffdb"


# runs and approvals that are too old ----------------------------------------------------------


def _set_back(store, days: int) -> None:
    """Everything the store holds happened ``days`` days earlier."""
    if store.backend == "postgres":
        with store.pool.connection() as conn:
            for table, columns in (
                ("runs", ("started_at", "updated_at")),
                ("incidents", ("created_at", "updated_at")),
                ("approvals", ("requested_at", "decided_at")),
            ):
                sets = ", ".join(f"{c} = {c} - make_interval(days => {days})" for c in columns)
                conn.execute(f"UPDATE {table} SET {sets}")
        return
    for rows in (store.runs, store.incidents, store.approvals):
        for row in rows.values():
            for column in ("started_at", "updated_at", "created_at", "requested_at", "decided_at"):
                if row.get(column):
                    then = datetime.fromisoformat(row[column]) - timedelta(days=days)
                    row[column] = then.isoformat()


def _outcomes(service: IncidentService) -> list[str]:
    return [r.split(":")[1] for r in service.recover_stale_runs(60)]


@pytest.mark.parametrize("stopped", ["before execute", "after the approval", "without a run"])
def test_a_run_that_stopped_long_ago_goes_to_a_human_and_does_not_act(platform_on, stopped):
    platform = platform_on()
    service = IncidentService(platform)
    if stopped == "before execute":
        _stopped_before_execute(service)
    elif stopped == "without a run":
        _incident_without_run(service)
    else:
        incident, approval = _waiting(service)
        service.decide_approval(
            incident, "approve", "alice", "agreed", approval_id=approval["id"], resume=False
        )
    _set_back(platform.store, 40)
    if stopped == "without a run":  # its run is new, the incident is not
        assert _outcomes(service) == []
        (run,) = platform.store.runs_for("inc-old")
        assert service.resume(run["id"]).status == "escalated"
    else:
        assert _outcomes(service) == ["escalated"]
    (incident,) = platform.store.list_incidents()
    state = service.state_of(incident["id"])
    assert incident["status"] == "escalated" and state.actions == []
    assert "no progress for 960 h, the limit is 24 h" in state.escalation_reason
    assert state.escalation_reason in state.postmortem
    assert [e for e in platform.store.audit_entries() if e["kind"] == "action"] == []
    assert platform.publisher.values("action.executed") == []
    assert _outcomes(service) == []


def test_a_run_within_the_age_limit_goes_on(platform_on):
    service = IncidentService(platform_on(max_run_age_s=3 * 86_400))
    _stopped_before_execute(service)
    _set_back(service.p.store, 2)
    assert _outcomes(service) == ["mitigated"]


def test_a_request_that_nobody_decided_for_a_day_expires(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    incident, approval = _waiting(service)
    assert _outcomes(service) == []  # still waiting
    _set_back(platform.store, 2)
    with pytest.raises(ConflictError, match="more than 24 h ago"):
        service.decide_approval(incident, "approve", "alice", "yes", approval_id=approval["id"])
    assert platform.store.pending_approval(incident)  # nothing was decided
    assert _outcomes(service) == ["escalated"]
    row = platform.store.get_approval(approval["id"])
    assert (row["status"], row["approver"]) == ("rejected", "policy")
    assert platform.store.pending_approval(incident) is None
    outcomes = [e["outcome"] for e in platform.store.audit_entries() if e["kind"] == "approval"]
    assert outcomes == ["requested", "expired"]
    assert service.state_of(incident).actions == []


def test_an_action_of_long_ago_keeps_its_outcome_when_its_run_is_escalated(platform_on):
    """The process stopped between the outcome of the action and the checkpoint."""
    platform = platform_on()
    service = IncidentService(platform)
    real = platform.store.save_checkpoint

    def crash(*args):
        if args[2] == "execute":
            raise SimulatedCrash("killed after the action")
        return real(*args)

    platform.store.save_checkpoint = crash
    with pytest.raises(SimulatedCrash):
        service.handle_alert(_alert(service, S05))
    platform.store.save_checkpoint = real
    _set_back(platform.store, 40)
    assert _outcomes(service) == ["escalated"]
    (incident,) = platform.store.list_incidents()
    assert [a.outcome for a in service.state_of(incident["id"]).actions] == ["executed"]
    assert len([e for e in platform.store.audit_entries() if e["kind"] == "action"]) == 1


def test_a_new_alert_is_no_duplicate_of_an_incident_that_stopped_long_ago(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    _waiting(service)
    _set_back(platform.store, 40)
    state = service.handle_alert(_related_alert(), run=False)["state"]
    assert triage(state, service.context(platform.scenarios[S11])).status == "running"


# short outages, quick decisions, repeated alerts ------------------------------------------------


@pytest.mark.parametrize("stored", [False, True], ids=["not stored", "only the answer was lost"])
def test_a_short_outage_after_an_action_does_not_lose_its_outcome(platform_on, monkeypatch, stored):
    platform = platform_on()
    service = IncidentService(platform)
    real, calls = platform.store.finish_action, []

    def blip(*args):
        calls.append(args)
        if len(calls) > 1:
            return real(*args)
        if stored:
            real(*args)
        raise ConnectionError("the database is gone for a moment")

    monkeypatch.setattr(platform.store, "finish_action", blip)
    result = service.handle_alert(_alert(service, S05))
    assert result["status"] == "mitigated" and len(calls) == 2
    (entry,) = [e for e in platform.store.audit_entries() if e["kind"] == "action"]
    assert entry["outcome"] == "executed"
    (event,) = platform.publisher.values("action.executed")
    assert event["outcome"] == "executed"


@pytest.mark.parametrize("why", ["long outage", "lock lost", "no outage"])
def test_storing_an_outcome_is_not_tried_for_ever(make_platform, monkeypatch, why):
    monkeypatch.setattr(nodes, "STORE_OUTCOME_FOR_S", 0.25)
    service = IncidentService(make_platform())
    ctx, calls = service.context(service.p.scenarios[S05]), []
    if why == "lock lost":
        ctx.cancel.set()

    def down(*args):
        calls.append(args)
        raise RuntimeError("bug") if why == "no outage" else ConnectionError("gone")

    monkeypatch.setattr(service.p.store, "finish_action", down)
    with pytest.raises((ConnectionError, RuntimeError)):
        nodes._store_outcome(ctx, "k", "executed", "done", 1, {})
    assert len(calls) == (2 if why == "long outage" else 1)


def test_a_decision_before_the_wait_is_stored_is_acted_on_at_once(platform_on, monkeypatch):
    """The approval can be seen, and announced, before the run has stored that it waits for it."""
    platform = platform_on()
    service, other = IncidentService(platform), IncidentService(platform)
    real, busy = nodes.announce_approval, []

    def announce(store, publisher, row):
        real(store, publisher, row)
        with pytest.raises(LockBusy) as error:
            other.decide_approval(
                row["incident_id"], "approve", "bob", "quick", approval_id=row["id"]
            )
        busy.append(error)
        return True

    monkeypatch.setattr(nodes, "announce_approval", announce)
    assert service.handle_alert(_alert(service, S11))["status"] == "mitigated"
    assert len(busy) == 1


def test_a_repeated_alert_joins_the_incident_that_its_first_one_is_a_duplicate_of(platform_on):
    platform = platform_on()
    service = IncidentService(platform)
    incident, approval = _waiting(service)
    first = service.handle_alert(_related_alert())
    assert first["status"] == "duplicate"
    for _ in range(3):
        again = service.handle_alert(_related_alert())
        assert again == {"incident_id": incident, "outcome": "deduplicated"}
    assert len(platform.store.alerts_for(incident)) == 4
    service.decide_approval(incident, "approve", "alice", "agreed", approval_id=approval["id"])
    assert service.handle_alert(_related_alert())["outcome"] == "opened"  # that one is closed


def test_incidents_that_closed_each_other_do_not_hang_a_repeated_alert(platform_on):
    """An earlier version could close two related incidents as duplicates of each other."""
    platform = platform_on()
    service = IncidentService(platform)
    a = service.handle_alert(_related_alert(), run=False)["incident_id"]
    b = service.handle_alert(_alert(service, S11), run=False)["incident_id"]
    platform.store.update_incident(a, status="duplicate", duplicate_of=b)
    platform.store.update_incident(b, status="duplicate", duplicate_of=a)
    assert service.handle_alert(_related_alert(), run=False)["outcome"] == "opened"
