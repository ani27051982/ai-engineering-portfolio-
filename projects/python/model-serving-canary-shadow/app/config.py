"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    return int(raw) if raw not in (None, "") else default


def _env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    return float(raw) if raw not in (None, "") else default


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

    @property
    def resolved_state_file(self) -> Path:
        return self.router_state_file or (self.registry_dir / "router_state.json")

    @classmethod
    def from_env(cls) -> "Settings":
        state_file = os.getenv("ROUTER_STATE_FILE")
        return cls(
            registry_dir=Path(os.getenv("REGISTRY_DIR", "model_registry")),
            model_name=os.getenv("MODEL_NAME", "breast-cancer-classifier"),
            admin_token=os.getenv("ADMIN_TOKEN") or None,
            router_state_file=Path(state_file) if state_file else None,
            log_capacity=_env_int("LOG_CAPACITY", 10_000),
            canary_mirror=_env_bool("CANARY_MIRROR", True),
            gates=GateConfig.from_env(),
            mlflow_tracking_uri=os.getenv("MLFLOW_TRACKING_URI") or None,
        )
