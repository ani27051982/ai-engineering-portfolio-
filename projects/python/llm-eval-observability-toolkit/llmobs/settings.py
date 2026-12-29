# Settings from the environment and the paths of the shared configuration files.
#
# Without DATABASE_URL, REDIS_URL and KAFKA_BOOTSTRAP_SERVERS everything runs in memory; each
# one that is set switches its part to the real service (Postgres as the system of record, Redis
# for rate limits and the judge cache, Kafka for span and alert events). A bad value stops the start
# with the variable named (ConfigError, exit code 2).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from llmobs.config import ConfigError

PROJECT_ROOT = Path(__file__).resolve().parents[1]


JUDGES = ("standin", "openai", "anthropic")
COMPRESSION_TYPES = ("none", "gzip", "snappy", "lz4", "zstd")


def env_number(env: Mapping[str, str], name: str, default: float, kind: type = int, minimum: float = 1) -> float:
    text = env.get(name, "").strip()
    if not text:
        return kind(default)
    try:
        value = kind(text)
    except ValueError as exc:
        raise ConfigError(f"{name} must be a number, got {text!r}") from exc
    if not minimum <= value < float("inf"):
        raise ConfigError(f"{name} must be at least {minimum}, got {text!r}")
    return value


def env_flag(env: Mapping[str, str], name: str, default: bool) -> bool:
    text = env.get(name, "").strip().lower()
    if text in ("true", "1", "yes"):
        return True
    if text in ("false", "0", "no"):
        return False
    if text:
        raise ConfigError(f"{name} must be true or false, got {text!r}")
    return default


def _path(env: Mapping[str, str], name: str, default: str) -> Path:
    value = env.get(name, "").strip()
    return Path(value) if value else PROJECT_ROOT / default


@dataclass(frozen=True)
class Paths:
    span_schema: Path
    schemas_dir: Path
    prices: Path
    evaluators: Path
    alert_rules: Path
    gate: Path
    dataset: Path
    variants: Path
    scenario: Path

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Paths:
        env = os.environ if env is None else env
        return cls(
            span_schema=PROJECT_ROOT / "schemas" / "span.v1.schema.json",
            schemas_dir=PROJECT_ROOT / "schemas",
            prices=_path(env, "LLMOBS_PRICES_FILE", "config/prices.yaml"),
            evaluators=_path(env, "LLMOBS_EVALUATORS_FILE", "config/evaluators.yaml"),
            alert_rules=_path(env, "LLMOBS_ALERT_RULES_FILE", "config/alert_rules.yaml"),
            gate=_path(env, "LLMOBS_GATE_FILE", "config/gate.yaml"),
            dataset=_path(env, "LLMOBS_DATASET_FILE", "data/datasets/offline_eval.jsonl"),
            variants=_path(env, "LLMOBS_VARIANTS_FILE", "data/variants.yaml"),
            scenario=_path(env, "LLMOBS_SCENARIO_FILE", "data/scenarios/demo_day.yaml"),
        )


@dataclass(frozen=True)
class Settings:
    database_url: str | None = None
    db_schema: str = "public"
    redis_url: str | None = None
    redis_prefix: str = "llmobs-py:"
    kafka_bootstrap: str | None = None
    kafka_prefix: str = "llmobs-py"
    kafka_client: dict[str, str] = field(default_factory=dict)
    kafka_compression: str = "none"
    api_keys: frozenset[str] = frozenset()
    ingest_rate_per_min: int = 600
    max_batch_spans: int = 1000
    max_body_bytes: int = 8 * 1024 * 1024
    alerts_schedule: bool = True
    outbox_poll_s: float = 0.5
    outbox_retention_days: float = 7.0
    judge_provider: str = "standin"
    openai_api_key: str | None = None
    anthropic_api_key: str | None = None
    openai_model: str = "gpt-4o-mini"
    anthropic_model: str = "claude-sonnet-5-5"
    paths: Paths = field(default_factory=Paths.from_env)

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        env = dict(os.environ if env is None else env)

        def opt(name: str) -> str | None:
            value = env.get(name, "").strip()
            return value or None

        # librdkafka settings for managed brokers (TLS, SASL); passed through as given.
        kafka_client = {}
        for env_name, conf_name in (
            ("KAFKA_SECURITY_PROTOCOL", "security.protocol"),
            ("KAFKA_SASL_MECHANISM", "sasl.mechanism"),
            ("KAFKA_SASL_USERNAME", "sasl.username"),
            ("KAFKA_SASL_PASSWORD", "sasl.password"),
            ("KAFKA_SSL_CA_LOCATION", "ssl.ca.location"),
        ):
            if opt(env_name):
                kafka_client[conf_name] = env[env_name].strip()
        openai_key, anthropic_key = opt("OPENAI_API_KEY"), opt("ANTHROPIC_API_KEY")
        judge = opt("LLMOBS_JUDGE") or ("anthropic" if anthropic_key else "openai" if openai_key else "standin")
        # The default is "no compression"; a variable that is set but empty is a mistake, not a default.
        compression = env.get("KAFKA_COMPRESSION_TYPE", "none").strip().lower()
        if compression not in COMPRESSION_TYPES:
            raise ConfigError(f"KAFKA_COMPRESSION_TYPE must be one of {', '.join(COMPRESSION_TYPES)}, got {compression!r}")
        settings = cls(
            database_url=opt("DATABASE_URL"),
            db_schema=opt("LLMOBS_DB_SCHEMA") or "public",
            redis_url=opt("REDIS_URL"),
            redis_prefix=opt("LLMOBS_REDIS_PREFIX") or "llmobs-py:",
            kafka_bootstrap=opt("KAFKA_BOOTSTRAP_SERVERS"),
            kafka_prefix=opt("LLMOBS_KAFKA_PREFIX") or "llmobs-py",
            kafka_client=kafka_client,
            kafka_compression=compression,
            api_keys=frozenset(k.strip() for k in (opt("LLMOBS_API_KEYS") or "").split(",") if k.strip()),
            ingest_rate_per_min=env_number(env, "LLMOBS_INGEST_RATE_PER_MIN", 600),
            max_batch_spans=env_number(env, "LLMOBS_MAX_BATCH_SPANS", 1000),
            max_body_bytes=env_number(env, "LLMOBS_MAX_BODY_BYTES", 8 * 1024 * 1024),
            alerts_schedule=env_flag(env, "LLMOBS_ALERTS_SCHEDULE", True),
            outbox_poll_s=env_number(env, "LLMOBS_OUTBOX_POLL_S", 0.5, float, 0.01),
            outbox_retention_days=env_number(env, "LLMOBS_OUTBOX_RETENTION_DAYS", 7, float, 0),
            judge_provider=judge,
            openai_api_key=openai_key,
            anthropic_api_key=anthropic_key,
            openai_model=opt("OPENAI_MODEL") or "gpt-4o-mini",
            anthropic_model=opt("ANTHROPIC_MODEL") or "claude-sonnet-5-5",
            paths=Paths.from_env(env),
        )
        settings.check_judge()
        return settings

    def check_judge(self) -> None:
        """The configured judge must be the one that runs: never fall back to the stand-in silently."""
        if self.judge_provider not in JUDGES:
            raise ConfigError(f"LLMOBS_JUDGE must be one of {', '.join(JUDGES)}, got {self.judge_provider!r}")
        for name, key in (("anthropic", self.anthropic_api_key), ("openai", self.openai_api_key)):
            if self.judge_provider == name and not key:
                raise ConfigError(f"LLMOBS_JUDGE={name} needs {name.upper()}_API_KEY")

    def describe(self) -> dict[str, str]:
        """What is switched on, for logs and /readyz; never includes credentials."""
        return {
            "store": "postgres" if self.database_url else "memory",
            "redis": "on" if self.redis_url else "off (memory)",
            "kafka": f"on ({self.kafka_prefix})" if self.kafka_bootstrap else "off (in-process bus)",
            "judge": self.judge_provider,
        }
