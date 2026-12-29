# Author: Animesh Kumar Dubey

"""Suite files: YAML in, validated pydantic models out, with readable error messages."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Annotated, Any, Literal, Union

import yaml
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError
from referencing import Registry
from referencing.exceptions import Unresolvable
from referencing.jsonschema import DRAFT202012
from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator, model_validator


class SuiteError(Exception):
    """Raised when a suite file cannot be read or does not validate."""


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)


class Contains(_Model):
    type: Literal["contains"]
    value: str = Field(min_length=1)
    case_sensitive: bool = False


class NotContains(_Model):
    type: Literal["not_contains"]
    value: str = Field(min_length=1)
    case_sensitive: bool = False


class Regex(_Model):
    type: Literal["regex"]
    pattern: str
    ignore_case: bool = True

    @field_validator("pattern")
    @classmethod
    def _compiles(cls, value: str) -> str:
        try:
            re.compile(value)
        except re.error as exc:
            raise ValueError(f"invalid regular expression: {exc}") from exc
        return value


def _refs(node: Any) -> list[str]:
    """Every $ref string of a schema, wherever it stands."""
    if isinstance(node, dict):
        own = [node["$ref"]] if isinstance(node.get("$ref"), str) else []
        return own + [r for v in node.values() for r in _refs(v)]
    return [r for v in node for r in _refs(v)] if isinstance(node, list) else []


def _dangling_ref(schema: dict[str, Any]) -> str | None:
    """The first $ref inside the schema that points nowhere; check_schema does not look."""
    resolver = Registry().resolver_with_root(DRAFT202012.create_resource(schema))
    for ref in _refs(schema):
        if ref.startswith("#"):
            try:
                resolver.lookup(ref)
            except Unresolvable:
                return ref
    return None


class JsonSchema(_Model):
    type: Literal["json_schema"]
    json_schema: dict[str, Any] = Field(alias="schema")

    @field_validator("json_schema")
    @classmethod
    def _valid_schema(cls, value: dict[str, Any]) -> dict[str, Any]:
        try:
            Draft202012Validator.check_schema(value)
        except SchemaError as exc:
            raise ValueError(f"invalid JSON schema: {exc.message}") from exc
        dangling = None if "$id" in str(value) else _dangling_ref(value)
        if dangling:
            raise ValueError(f"invalid JSON schema: $ref {dangling!r} points nowhere")
        return value


class ToolCalled(_Model):
    type: Literal["tool_called"]
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


class ToolNotCalled(_Model):
    type: Literal["tool_not_called"]
    tool: str
    args: dict[str, Any] = Field(default_factory=dict)


class MaxToolCalls(_Model):
    type: Literal["max_tool_calls"]
    value: int = Field(ge=0)


class MaxLatencyMs(_Model):
    type: Literal["max_latency_ms"]
    value: float = Field(gt=0)


class MaxTokens(_Model):
    type: Literal["max_tokens"]
    value: int = Field(gt=0)


Check = Annotated[
    Union[
        Contains, NotContains, Regex, JsonSchema, ToolCalled, ToolNotCalled,
        MaxToolCalls, MaxLatencyMs, MaxTokens,
    ],
    Field(discriminator="type"),
]


class CaseInput(_Model):
    message: str = Field(min_length=1)
    context: dict[str, Any] = Field(default_factory=dict)


class JudgeSpec(_Model):
    rubric: str = Field(min_length=1)
    reference: str | None = None
    min_score: int = Field(default=3, ge=1, le=5)


class Case(_Model):
    id: str = Field(pattern=r"^[A-Za-z0-9_.-]+$")
    input: CaseInput
    tags: list[str] = Field(default_factory=list)
    critical: bool = False
    checks: list[Check] = Field(default_factory=list)
    judge: JudgeSpec | None = None

    @field_validator("input", mode="before")
    @classmethod
    def _string_input(cls, value: Any) -> Any:
        return {"message": value} if isinstance(value, str) else value

    @model_validator(mode="after")
    def _has_something_to_score(self) -> "Case":
        if not self.checks and self.judge is None:
            raise ValueError("a case needs at least one check or a judge rubric")
        return self


class Suite(_Model):
    suite: str = Field(min_length=1)
    description: str = ""
    target: str = "demo"
    trials: int = Field(default=1, ge=1, le=50)
    cases: list[Case] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_ids(self) -> "Suite":
        seen: set[str] = set()
        dupes = [c.id for c in self.cases if c.id in seen or seen.add(c.id)]
        if dupes:
            raise ValueError(f"duplicate case ids: {', '.join(sorted(set(dupes)))}")
        return self


CHECK_TYPES = {"contains", "not_contains", "regex", "json_schema", "tool_called", "tool_not_called",
               "max_tool_calls", "max_latency_ms", "max_tokens"}


def _location(loc: tuple[Any, ...], raw: Any) -> str:
    """('cases', 2, 'checks', 0, 'regex', 'pattern') -> cases[2](id=x).checks[0].pattern"""
    out, node = "", raw
    for part in loc:
        if isinstance(part, int):
            out += f"[{part}]"
            node = node[part] if isinstance(node, list) and part < len(node) else None
            if isinstance(node, dict) and "id" in node and "input" in node:
                out += f"(id={node['id']})"
        elif isinstance(node, dict) and part not in node and part in CHECK_TYPES:
            continue  # discriminator tag added by pydantic, not a key in the file
        else:
            out += ("." if out else "") + str(part)
            node = node.get(part) if isinstance(node, dict) else None
    return out or "(top level)"


def parse_suite(raw: Any, source: str = "<suite>") -> Suite:
    if not isinstance(raw, dict):
        raise SuiteError(f"{source}: expected a mapping at the top level")
    try:
        return Suite.model_validate(raw)
    except ValidationError as exc:
        lines = [f"{source}: {exc.error_count()} validation error(s)"]
        for err in exc.errors():
            msg = err["msg"].removeprefix("Value error, ")
            lines.append(f"  - {_location(err['loc'], raw)}: {msg}")
        raise SuiteError("\n".join(lines)) from None


def _refuse_repeated_keys(node: yaml.Node | None, seen: set[int]) -> None:
    """YAML keeps the last of two equal keys without a word; a second `checks:` would drop the first."""
    if node is None or id(node) in seen:
        return
    seen.add(id(node))
    if isinstance(node, yaml.MappingNode):
        first: dict[tuple[str, str], int] = {}
        for key, value in node.value:
            if isinstance(key, yaml.ScalarNode):
                name, line = (key.tag, key.value), key.start_mark.line + 1
                if name in first and key.tag != "tag:yaml.org,2002:merge":
                    raise SuiteError(f"key '{key.value}' on line {line} repeats the one on line {first[name]}: "
                                     "only the last would count")
                first[name] = line
            _refuse_repeated_keys(value, seen)
    elif isinstance(node, yaml.SequenceNode):
        for item in node.value:
            _refuse_repeated_keys(item, seen)


def _parse_yaml(text: str) -> Any:
    loader = yaml.SafeLoader(text)
    try:
        node = loader.get_single_node()
        _refuse_repeated_keys(node, set())
        return None if node is None else loader.construct_document(node)
    finally:
        loader.dispose()


def load_suite(path: str | Path) -> Suite:
    path = Path(path)
    try:
        raw = _parse_yaml(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        raise SuiteError(f"{path}: file not found") from None
    except (OSError, UnicodeDecodeError) as exc:
        raise SuiteError(f"{path}: cannot be read: {exc}") from None
    except SuiteError as exc:
        raise SuiteError(f"{path}: {exc}") from None
    except yaml.YAMLError as exc:
        raise SuiteError(f"{path}: invalid YAML: {exc}") from None
    return parse_suite(raw, str(path))
