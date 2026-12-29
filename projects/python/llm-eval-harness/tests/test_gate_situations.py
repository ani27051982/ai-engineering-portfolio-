# Author: Animesh Kumar Dubey

"""The promise of the gate as a table: it never passes when something was not measured.

Every situation goes through the command line in every way a run is made: in this process (local), over the
coordinator and workers (memory: the Kafka code on an in-memory bus), from a stored results.json
(`evalh compare`), and as the read API shows it. The exit code has to say it: 1 when the gate compared and
refuses, 2 when what it was given is not a run or a baseline at all, never 0.

The suite has 10 cases of 3 trials, so one lost trial (3.3%) stays inside the allowed drop of 5%: these
situations fail because of the hole, not because of the pass rate.
"""

import json
import warnings

import pytest

from evalh import cli, wiring
from evalh.cli import main
from evalh.judge import JudgeResult
from evalh.trace import Trace

with warnings.catch_warnings():
    warnings.simplefilter("ignore")
    from fastapi.testclient import TestClient

WAYS = ("local", "memory", "stored", "api")
ENV = {"LLM_PROVIDER": "stub"}

SUITE = "suite: s\ntrials: 3\ncases:\n" + "".join(
    f"  - id: c{i}\n    input: question {i}\n    critical: {'true' if i == 0 else 'false'}\n"
    f"    checks: [{{type: not_contains, value: secret}}]\n"
    + ("    judge: {rubric: is polite}\n" if i in (0, 5) else "") for i in range(10))


class Agent:
    """Answers every question, except where `broken` says how the n-th call of a case goes wrong."""

    name = "agent"

    def __init__(self, broken=None):
        self.broken, self.calls = broken or (lambda case_id, n: None), {}

    def run(self, case_input, seed, case_id=""):
        n = self.calls[case_id] = self.calls.get(case_id, 0) + 1
        wrong = self.broken(case_id, n)
        if isinstance(wrong, Exception):
            raise wrong
        return wrong or Trace(output="a polite answer", latency_ms=5.0, input_tokens=3, output_tokens=4)


class FakeJudge:
    label = "judge"

    def __init__(self, broken=None):
        self.broken, self.calls = broken or (lambda n: None), 0

    def grade(self, spec, user_message, answer):
        self.calls += 1
        wrong = self.broken(self.calls)
        if isinstance(wrong, Exception):
            raise wrong
        return wrong or JudgeResult(4, "fine")


@pytest.fixture
def gate_exit(tmp_path, monkeypatch, capsys):
    """Runs one situation one way and returns (exit code, everything printed)."""
    # Workers retry a failing agent; without the pause between the attempts.
    monkeypatch.setattr("evalh.distributed.worker.time.sleep", lambda _: None)

    def use(agent, judge):
        monkeypatch.setattr(cli, "build_target", lambda name, env: (agent, "agent model"))
        monkeypatch.setattr(wiring, "build_target", lambda name, env: (agent, "agent model"))
        monkeypatch.setattr(cli, "build_judge", lambda env: judge)

    def run(way, *, agent=None, judge=None, suite=None, change_results=None, baseline=None, args=()):
        suite_file, base_file = tmp_path / "suite.yaml", tmp_path / "baselines" / "base.json"
        suite_file.write_text(SUITE)
        use(Agent(), FakeJudge())
        assert main(["baseline", str(suite_file), "--target", "http://agent", "--out", str(base_file)], ENV) == 0
        if baseline is not None:
            data = baseline(json.loads(base_file.read_text()))
            base_file.write_text(data if isinstance(data, str) else json.dumps(data))
        if suite is not None:
            suite_file.write_text(suite)
        use(agent or Agent(), judge or FakeJudge())
        out = tmp_path / "reports" / "r"
        cmd = ["run", str(suite_file), "--target", "http://agent", "--out", str(out), *args]
        capsys.readouterr()
        if way in ("local", "memory"):
            code = main([*cmd, "--transport", way, "--baseline", str(base_file)], ENV)
        else:
            assert main(cmd, ENV) == 0  # without a baseline a run is only recorded
            results = out / "results.json"
            if change_results is not None:
                data = change_results(json.loads(results.read_text()))
                results.write_text(data if isinstance(data, str) else json.dumps(data))
            if way == "stored":
                code = main(["compare", str(results), str(base_file)], ENV)
            else:
                from evalh.api import create_app

                env = {"EVALH_API_SOURCE": "reports", "EVALH_REPORTS_DIR": str(tmp_path / "reports"),
                       "EVALH_BASELINES_DIR": str(base_file.parent), "EVALH_SUITES_DIR": str(tmp_path)}
                with TestClient(create_app(env)) as client:
                    (stored,) = client.get("/runs").json()
                assert stored["gate"]["evaluated"] is True
                print("\n".join(stored["gate"]["failures"]))
                code = 0 if stored["gate"]["passed"] else 1
        printed = capsys.readouterr()
        return code, printed.out + printed.err

    return run


def once(case_id, wrong):
    """The agent goes wrong in one trial of one case; three times in a row, so that a worker's retries do too."""
    return Agent(lambda cid, n: wrong if cid == case_id and n <= (3 if isinstance(wrong, Exception) else 1) else None)


@pytest.mark.parametrize("way", WAYS)
def test_a_complete_run_without_a_regression_passes(gate_exit, way):
    code, out = gate_exit(way)
    assert code == 0, out


@pytest.mark.parametrize("way", WAYS)
@pytest.mark.parametrize(("situation", "reason"), [
    # the judge did not measure
    (dict(judge=FakeJudge(lambda n: JudgeResult(None, "", "judge_error: HTTP 400"))), "could not grade 6 trial(s)"),
    (dict(judge=FakeJudge(lambda n: JudgeResult(None, "", "judge_error: HTTP 529") if n == 4 else None)),
     "could not grade 1 trial(s)"),
    (dict(judge=FakeJudge(lambda n: RuntimeError("judge crashed"))), "could not grade 6 trial(s)"),
    (dict(judge=FakeJudge(lambda n: JudgeResult(None, "no idea"))), "could not grade 6 trial(s)"),
    # the agent did not answer
    (dict(agent=Agent(lambda case_id, n: ConnectionError("refused"))), "30 trial(s) have no result"),
    (dict(agent=lambda: once("c7", ConnectionError("refused"))), "trial(s) have no result"),
    # another set of cases, or another suite
    (dict(suite=SUITE.replace("id: c0", "id: renamed")), "c0 (critical)"),
    (dict(suite=SUITE.replace("id: c7", "id: renamed")), "not in this run: c7"),
    # a baseline with holes of its own
    (dict(baseline=lambda b: {**b, "summary": {**b["summary"], "judge_errors": 2}}), "the baseline is incomplete"),
    (dict(baseline=lambda b: {**b, "cases": [{**c, "passed": 0, "pass_rate": 0.0} for c in b["cases"]]}),
     "no trial passed in the baseline"),
    (dict(baseline=lambda b: {**b, "cases": [{**c, "mean_judge_score": 4.0} for c in b["cases"]]}),
     "have none in this run"),
], ids=["judge down", "judge down once", "judge crashes", "judge without a score", "agent down", "agent down once",
        "critical case renamed", "case renamed", "baseline with judge errors",
        "baseline where nothing passed", "judge scores lost"])
def test_a_hole_in_the_measurement_fails_the_gate(gate_exit, way, situation, reason):
    if callable(situation.get("agent")):
        situation = {**situation, "agent": situation["agent"]()}
    for part in ("agent", "judge"):  # shared by the parametrised cases: start counting afresh
        if part in situation:
            situation[part].calls = {} if part == "agent" else 0
    code, out = gate_exit(way, **situation)
    assert code == 1, out
    assert reason in out


@pytest.mark.parametrize("way", ["local", "memory", "stored"])
@pytest.mark.parametrize(("situation", "note"), [
    (dict(suite=SUITE + "  - {id: extra, input: hi, critical: true, checks: [{type: contains, value: a}]}\n"),
     "note: 1 new case(s) have no baseline to compare with yet: extra"),
    (dict(baseline=lambda b: {**b, "summary": {**b["summary"], "mean_judge_score": None}}),
     "note: this run has judge scores but the baseline has none"),
], ids=["new case", "judge new"])
def test_what_only_the_new_run_has_is_a_note(gate_exit, way, situation, note):
    """With --baseline-from-db a run that adds a case must be able to pass, or it could never be the next baseline."""
    code, out = gate_exit(way, **situation)
    assert code == 0 and note in out, out


@pytest.mark.parametrize("way", ["local", "memory", "stored"])
def test_a_run_of_another_suite_fails_the_gate(gate_exit, way):
    code, out = gate_exit(way, suite=SUITE.replace("suite: s", "suite: other"))
    assert code == 1 and "the baseline is of another suite: 's', this run is of 'other'" in out


def test_a_run_whose_workers_never_answer_fails_the_gate(gate_exit, monkeypatch):
    monkeypatch.setattr("evalh.distributed.cluster.start_workers", lambda *a, **k: [])
    code, out = gate_exit("memory", args=["--timeout", "0.2"])
    assert code == 1 and "30 trial(s) have no result" in out and "30 timed out" in out


def test_one_result_that_never_arrives_fails_the_gate(gate_exit, monkeypatch):
    from evalh.distributed import worker

    send, sent = worker.produce_and_wait, []

    def lose_the_fifth(*args):
        sent.append(args)
        return (0, 0) if len(sent) == 5 else send(*args)

    monkeypatch.setattr(worker, "produce_and_wait", lose_the_fifth)
    code, out = gate_exit("memory", args=["--timeout", "3"])
    assert code == 1 and "1 trial(s) have no result" in out and "Pass rate 0.967" in out


def cases(change):
    return lambda run: {**run, "cases": [change(c) if c["id"] == "c3" else c for c in run["cases"]]}


@pytest.mark.parametrize(("change", "code", "reason"), [
    (lambda r: json.dumps(r)[:-200], 2, "invalid JSON"),
    (lambda r: "", 2, "invalid JSON"),
    (lambda r: "[]", 2, "not a JSON object"),
    (lambda r: "{}", 2, "names no suite"),
    (lambda r: {**r, "cases": []}, 2, "has no cases"),
    (lambda r: {k: v for k, v in r.items() if k != "summary"}, 2, "no usable summary"),
    (lambda r: {**r, "cases": r["cases"] + r["cases"][:1]}, 2, "c0 is in it twice"),
    (cases(lambda c: {**c, "trials": 0, "passed": 0}), 2, "c3 has no valid trial counts"),
    (cases(lambda c: {**c, "passed": float("nan")}), 2, "c3 has no valid trial counts"),
    (cases(lambda c: {**c, "passed": 4}), 2, "c3 has no valid trial counts"),
    (cases(lambda c: {**c, "mean_judge_score": float("nan")}), 2, "judge score of nan"),
    (lambda r: {**r, "summary": {**r["summary"], "mean_judge_score": float("inf")}}, 2, "no usable summary"),
    (cases(lambda c: {**c, "trials": 2, "passed": 2}), 1, "c3 (2 of 3)"),
], ids=["cut off", "empty file", "a list", "empty object", "no cases", "no summary", "case twice", "zero trials",
        "NaN passed", "more passed than trials", "NaN judge score", "infinite judge score", "stopped half-way"])
def test_a_file_that_is_not_a_complete_run_never_passes(gate_exit, change, code, reason):
    """The same broken file as the run and as the baseline."""
    for given in (dict(change_results=change), dict(baseline=change)):
        got, out = gate_exit("stored", **given)
        assert got == code, out
        assert reason in out


def test_a_results_file_cannot_talk_its_way_past_the_gate(gate_exit):
    """The counts of the cases decide, not the summary beside them, and every counted trial must be there."""
    def worse(run):
        return {**run, "cases": [{**c, "passed": 1, "status": "pass"} for c in run["cases"]]}

    code, out = gate_exit("stored", change_results=worse)
    assert code == 1 and "pass rate dropped by 0.6667" in out
    code, out = gate_exit("stored", change_results=cases(lambda c: {**c, "trial_results": c["trial_results"][:1]}))
    assert code == 1 and "do not hold every trial they count: c3" in out


def test_a_stored_run_of_the_previous_version_with_judge_errors_fails(gate_exit):
    """That version let a trial pass when the judge failed, and did not write trial_errors."""
    def as_before(run):
        c = run["cases"][0]
        c["judge_errors"], c["mean_judge_score"] = 3, None
        for t in c["trial_results"]:
            t["judge"] = {"score": None, "reason": "", "error": "judge_error: HTTP 400", "attempts": 1}
        run["summary"]["judge_errors"] = 3
        del run["summary"]["trial_errors"]
        return run

    code, out = gate_exit("stored", change_results=as_before)
    assert code == 1 and "could not grade 3 trial(s)" in out


def exit_code(argv):
    try:
        return main(argv, ENV)
    except SystemExit as exc:  # argparse
        return exc.code


@pytest.mark.parametrize("args", [
    ["--baseline", ""], ["--baseline", "  "], ["--baseline", "no-such-file.json"], ["--baseline", "."],
    ["--trials", "0"], ["--trials", "-1"], ["--concurrency", "0"], ["--timeout", "nan"], ["--timeout", "0"],
    ["--max-pass-rate-drop", "nan"], ["--max-pass-rate-drop", "inf"], ["--max-pass-rate-drop", "5"],
    ["--max-judge-drop", "nan"], ["--max-judge-drop", "-1"],
], ids=" ".join)
def test_arguments_that_would_switch_the_gate_off_exit_2(tmp_path, monkeypatch, args):
    suite = tmp_path / "suite.yaml"
    suite.write_text(SUITE)
    ran = []
    monkeypatch.setattr(cli, "_execute", lambda *a: ran.append(a))
    assert exit_code(["run", str(suite), "--out", str(tmp_path / "out"), *args]) == 2
    assert ran == []  # refused before the first agent call


def test_no_baseline_is_written_from_an_incomplete_run(gate_exit, tmp_path, capsys):
    gate_exit("stored", judge=FakeJudge(lambda n: JudgeResult(None, "", "judge_error: HTTP 400")))
    target = tmp_path / "new.json"
    assert main(["baseline", "--from-results", str(tmp_path / "reports" / "r" / "results.json"), "--out",
                 str(target)], ENV) == 2
    assert "no baseline written, the run is incomplete: the judge could not grade 6 trial(s)" in capsys.readouterr().err
    assert not target.exists()


def test_a_crash_of_the_harness_is_not_reported_as_a_failed_gate(gate_exit, monkeypatch):
    def crash(*args, **kwargs):
        raise KeyError("a bug")

    monkeypatch.setattr("evalh.gate.compare", crash)
    code, out = gate_exit("local")
    assert code == 6 and "KeyError: 'a bug'" in out
