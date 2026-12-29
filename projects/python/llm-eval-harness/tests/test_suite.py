# Author: Animesh Kumar Dubey

"""Suite loading and validation errors."""

import pytest

from evalh.suite import Contains, JsonSchema, SuiteError, load_suite, parse_suite


def minimal(**case):
    base = {"id": "c1", "input": "hello", "checks": [{"type": "contains", "value": "hi"}]}
    base.update(case)
    return {"suite": "s", "cases": [base]}


def test_example_suite_loads(demo_suite):
    assert demo_suite.suite == "support-agent"
    assert len(demo_suite.cases) == 18
    assert sum(c.critical for c in demo_suite.cases) == 7
    assert demo_suite.trials == 3


def test_string_input_shorthand_and_discriminated_checks():
    suite = parse_suite(minimal(checks=[{"type": "contains", "value": "x"},
                                        {"type": "json_schema", "schema": {"type": "object"}}]))
    case = suite.cases[0]
    assert case.input.message == "hello" and case.input.context == {}
    assert isinstance(case.checks[0], Contains) and isinstance(case.checks[1], JsonSchema)


def test_unknown_check_type_is_reported_with_location():
    with pytest.raises(SuiteError) as err:
        parse_suite(minimal(checks=[{"type": "contanis", "value": "x"}]), "s.yaml")
    msg = str(err.value)
    assert "s.yaml" in msg and "cases[0](id=c1).checks[0]" in msg and "contanis" in msg


def test_invalid_regex_and_schema_are_rejected():
    with pytest.raises(SuiteError, match="invalid regular expression"):
        parse_suite(minimal(checks=[{"type": "regex", "pattern": "(unclosed"}]))
    with pytest.raises(SuiteError, match="invalid JSON schema"):
        parse_suite(minimal(checks=[{"type": "json_schema", "schema": {"type": "nonsense"}}]))


def test_duplicate_ids_and_empty_cases_are_rejected():
    dup = {"suite": "s", "cases": [minimal()["cases"][0], minimal()["cases"][0]]}
    with pytest.raises(SuiteError, match="duplicate case ids: c1"):
        parse_suite(dup)
    with pytest.raises(SuiteError, match="at least one check or a judge"):
        parse_suite(minimal(checks=[]))


def test_unknown_field_and_bad_judge_score():
    with pytest.raises(SuiteError, match="Extra inputs are not permitted"):
        parse_suite(minimal(critcal=True))
    with pytest.raises(SuiteError, match="judge.min_score"):
        parse_suite(minimal(judge={"rubric": "r", "min_score": 9}))


def test_file_errors(tmp_path):
    with pytest.raises(SuiteError, match="file not found"):
        load_suite(tmp_path / "missing.yaml")
    bad = tmp_path / "bad.yaml"
    bad.write_text("suite: [unclosed\n")
    with pytest.raises(SuiteError, match="invalid YAML"):
        load_suite(bad)


def test_a_repeated_key_is_an_error(tmp_path):
    path = tmp_path / "s.yaml"
    path.write_text("suite: s\ncases:\n  - id: a\n    input: hi\n    critical: true\n"
                    "    checks: [{type: contains, value: x}]\n    checks: [{type: contains, value: y}]\n")
    with pytest.raises(SuiteError, match="key 'checks' on line 7 repeats the one on line 6"):
        load_suite(path)


def test_yaml_anchors_and_merges_still_load(tmp_path):
    path = tmp_path / "s.yaml"
    path.write_text("suite: s\ncases:\n  - &a {id: a, input: hi, checks: [{type: contains, value: x}]}\n"
                    "  - {<<: *a, id: b}\n")
    assert [c.id for c in load_suite(path).cases] == ["a", "b"]


def test_a_schema_reference_that_points_nowhere_is_an_error():
    def suite(ref):
        return minimal(checks=[{"type": "json_schema", "schema": {"$ref": ref, "$defs": {"a": {"type": "object"}}}}])

    parse_suite(suite("#/$defs/a"))
    with pytest.raises(SuiteError, match="points nowhere"):
        parse_suite(suite("#/$defs/b"))


def test_a_directory_is_reported_as_a_suite_error(tmp_path):
    with pytest.raises(SuiteError, match="cannot be read"):
        load_suite(tmp_path)
