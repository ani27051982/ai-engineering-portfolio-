"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
import socket
from dataclasses import dataclass, field
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


def _env_str(name: str, default: str | None = None) -> str | None:
    raw = os.getenv(name)
    return raw.strip() if raw not in (None, "") and raw.strip() else default


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw in (None, ""):
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class GateConfig:
    """Thresholds a candidate must meet before it can be promoted."""

    min_samples: int = 100
    min_agreement: float = 0.90
    max_error_rate: float = 0.01
    max_mean_probability_delta: float = 0.15
    max_offline_auc_drop: float = 0.01

    @classmethod
    def from_env(cls) -> "GateConfig":
        return cls(
            min_samples=_env_int("GATE_MIN_SAMPLES", cls.min_samples),
            min_agreement=_env_float("GATE_MIN_AGREEMENT", cls.min_agreement),
            max_error_rate=_env_float("GATE_MAX_ERROR_RATE", cls.max_error_rate),
            max_mean_probability_delta=_env_float(
                "GATE_MAX_MEAN_PROB_DELTA", cls.max_mean_probability_delta
            ),
            max_offline_auc_drop=_env_float("GATE_MAX_OFFLINE_AUC_DROP", cls.max_offline_auc_drop),
        )


@dataclass(frozen=True)
class Settings:
    registry_dir: Path = Path("model_registry")
    model_name: str = "breast-cancer-classifier"
    admin_token: str | None = None
    router_state_file: Path | None = None
    log_capacity: int = 10_000
    canary_mirror: bool = True
    gates: GateConfig = field(default_factory=GateConfig)
    mlflow_tracking_uri: str | None = None

    # Which registry: auto (MLflow if configured and installed, else Postgres if
    # DATABASE_URL is set, else local files), local, postgres or mlflow.
    registry_backend: str = "auto"
    # PostgreSQL (system of record when DATABASE_URL is set)
    database_url: str | None = None
    db_pool_min: int = 1
    db_pool_max: int = 10
    db_migrate_on_start: bool = True
    # Postgres registry artifacts: bytea in the database by default, or files under this
    # directory (a shared volume or bucket mount) with only the path in the database.
    artifact_dir: Path | None = None
    # Prediction log for the comparison report: auto (postgres when DATABASE_URL is set,
    # else memory), memory or postgres.
    prediction_log: str = "auto"
    pg_writer_queue: int = 10_000  # direct writer (Postgres log without Kafka)

    # Redis: shared router state and the release lock across replicas
    redis_url: str | None = None
    redis_key_prefix: str = "msg:"
    router_cache_ttl_s: float = 2.0
    release_lock_ttl_s: float = 30.0

    # Kafka: prediction.logged and release events
    kafka_bootstrap_servers: str | None = None
    kafka_enabled: bool = True  # only matters when kafka_bootstrap_servers is set
    kafka_client_id: str = "model-serving"
    topic_predictions: str = "model-serving.predictions"
    topic_predictions_dlq: str = "model-serving.predictions.dlq"
    topic_releases: str = "model-serving.releases"
    kafka_buffer_messages: int = 100_000
    log_consumer_group: str = "model-serving-log-writer"
    log_consumer_batch: int = 500
    max_attempts: int = 5
    retry_backoff_ms: int = 200
    retry_backoff_max_ms: int = 5_000
    publish_timeout_s: float = 10.0

    replica_id: str = field(default_factory=socket.gethostname)

    @property
    def resolved_state_file(self) -> Path:
        return self.router_state_file or (self.registry_dir / "router_state.json")

    @property
    def kafka_on(self) -> bool:
        return bool(self.kafka_bootstrap_servers) and self.kafka_enabled

    @property
    def resolved_prediction_log(self) -> str:
        if self.prediction_log in ("memory", "postgres"):
            return self.prediction_log
        return "postgres" if self.database_url else "memory"

    @property
    def prediction_transport(self) -> str:
        """How records reach the comparison log: memory, kafka (a consumer writes them to
        Postgres) or direct (a background writer inserts them into Postgres)."""
        if self.resolved_prediction_log == "memory":
            return "memory"
        return "kafka" if self.kafka_on else "direct"

    def validate(self) -> "Settings":
        if self.registry_backend not in {"auto", "local", "postgres", "mlflow"}:
            raise ValueError(f"REGISTRY_BACKEND must be auto, local, postgres or mlflow, "
                             f"got {self.registry_backend!r}")
        if self.prediction_log not in {"auto", "memory", "postgres"}:
            raise ValueError(f"PREDICTION_LOG must be auto, memory or postgres, "
                             f"got {self.prediction_log!r}")
        if (self.registry_backend == "postgres" or self.prediction_log == "postgres") \
                and not self.database_url:
            raise ValueError("a Postgres registry or prediction log needs DATABASE_URL")
        return self

    @classmethod
    def from_env(cls) -> "Settings":
        state_file = os.getenv("ROUTER_STATE_FILE")
        artifact_dir = _env_str("ARTIFACT_DIR")
        d = cls()
        return cls(
            registry_dir=Path(os.getenv("REGISTRY_DIR", "model_registry")),
            model_name=os.getenv("MODEL_NAME", "breast-cancer-classifier"),
            admin_token=os.getenv("ADMIN_TOKEN") or None,
            router_state_file=Path(state_file) if state_file else None,
            log_capacity=_env_int("LOG_CAPACITY", 10_000),
            canary_mirror=_env_bool("CANARY_MIRROR", True),
            gates=GateConfig.from_env(),
            mlflow_tracking_uri=os.getenv("MLFLOW_TRACKING_URI") or None,
            registry_backend=_env_str("REGISTRY_BACKEND", d.registry_backend),
            database_url=_env_str("DATABASE_URL"),
            db_pool_min=_env_int("DB_POOL_MIN", d.db_pool_min),
            db_pool_max=_env_int("DB_POOL_MAX", d.db_pool_max),
            db_migrate_on_start=_env_bool("DB_MIGRATE_ON_START", d.db_migrate_on_start),
            artifact_dir=Path(artifact_dir) if artifact_dir else None,
            prediction_log=_env_str("PREDICTION_LOG", d.prediction_log),
            pg_writer_queue=_env_int("PG_WRITER_QUEUE", d.pg_writer_queue),
            redis_url=_env_str("REDIS_URL"),
            redis_key_prefix=_env_str("REDIS_KEY_PREFIX", d.redis_key_prefix),
            router_cache_ttl_s=_env_float("ROUTER_CACHE_TTL_S", d.router_cache_ttl_s),
            release_lock_ttl_s=_env_float("RELEASE_LOCK_TTL_S", d.release_lock_ttl_s),
            kafka_bootstrap_servers=_env_str("KAFKA_BOOTSTRAP_SERVERS"),
            kafka_enabled=_env_bool("KAFKA_ENABLED", d.kafka_enabled),
            kafka_client_id=_env_str("KAFKA_CLIENT_ID", d.kafka_client_id),
            topic_predictions=_env_str("KAFKA_TOPIC_PREDICTIONS", d.topic_predictions),
            topic_predictions_dlq=_env_str("KAFKA_TOPIC_PREDICTIONS_DLQ", d.topic_predictions_dlq),
            topic_releases=_env_str("KAFKA_TOPIC_RELEASES", d.topic_releases),
            kafka_buffer_messages=_env_int("KAFKA_BUFFER_MESSAGES", d.kafka_buffer_messages),
            log_consumer_group=_env_str("KAFKA_LOG_CONSUMER_GROUP", d.log_consumer_group),
            log_consumer_batch=_env_int("KAFKA_LOG_CONSUMER_BATCH", d.log_consumer_batch),
            max_attempts=_env_int("KAFKA_MAX_ATTEMPTS", d.max_attempts),
            retry_backoff_ms=_env_int("KAFKA_RETRY_BACKOFF_MS", d.retry_backoff_ms),
            retry_backoff_max_ms=_env_int("KAFKA_RETRY_BACKOFF_MAX_MS", d.retry_backoff_max_ms),
            publish_timeout_s=_env_float("KAFKA_PUBLISH_TIMEOUT_S", d.publish_timeout_s),
            replica_id=_env_str("REPLICA_ID") or _env_str("HOSTNAME") or d.replica_id,
        ).validate()
