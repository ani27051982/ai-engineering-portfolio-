# Author: Animesh Kumar Dubey

"""Train two classifier versions and register them as v1 (production) and v2.

Usage:
    python -m scripts.train [--registry-dir model_registry] [--model-name NAME]
    DATABASE_URL=postgresql://... python -m scripts.train --if-empty   # Postgres registry
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from app.registry import build_registry
from app.training import bootstrap, sample_rows, seed_unfinished

EXAMPLES_DIR = Path(__file__).resolve().parent.parent / "examples"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-dir", default=os.getenv("REGISTRY_DIR", "model_registry"))
    parser.add_argument("--model-name", default=os.getenv("MODEL_NAME", "breast-cancer-classifier"))
    parser.add_argument(
        "--write-example",
        action="store_true",
        help="also (re)write examples/predict_request.json from the held out split",
    )
    parser.add_argument(
        "--database-url",
        default=os.getenv("DATABASE_URL"),
        help="register into the Postgres registry (migrations are applied first)",
    )
    parser.add_argument(
        "--if-empty",
        action="store_true",
        help="do nothing if the registry already has versions; finish a seed that was "
             "stopped half way (seed jobs)",
    )
    args = parser.parse_args(argv)

    pool = None
    backend = os.getenv("REGISTRY_BACKEND", "auto")
    if args.database_url and backend in ("auto", "postgres"):
        from app.db import make_pool, migrate

        pool = make_pool(args.database_url, max_size=2, application_name="model-serving-train")
        migrate(pool)
    try:
        registry = build_registry(
            args.registry_dir,
            args.model_name,
            os.getenv("MLFLOW_TRACKING_URI"),
            backend=backend,
            pool=pool,
            artifact_dir=os.getenv("ARTIFACT_DIR") or None,
            actor="scripts.train",
        )
        if args.if_empty and not seed_unfinished(registry):
            print(f"registry already has {len(registry.list_versions())} versions; nothing to do")
            print("production version:", registry.get_production())
            return 0
        return _train(registry, args.write_example, resume=args.if_empty)
    finally:
        if pool is not None:
            pool.close()


def _train(registry, write_example: bool, resume: bool = False) -> int:
    for mv in bootstrap(registry, resume=resume):
        print(f"registered {mv.version}: {mv.description}")
        print("  offline metrics:", json.dumps(mv.metrics, sort_keys=True))
    print("production version:", registry.get_production())

    if write_example:
        EXAMPLES_DIR.mkdir(exist_ok=True)
        payload = {"features": sample_rows(1)[0]}
        (EXAMPLES_DIR / "predict_request.json").write_text(json.dumps(payload, indent=2) + "\n")
        print("wrote", EXAMPLES_DIR / "predict_request.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
