# Author: Animesh Kumar Dubey

"""Run the retraining pipeline locally without Airflow: train, register, start shadow.

Usage:
    python -m pipelines.run_pipeline [--serving-url http://localhost:8000]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
from pathlib import Path

from pipelines.steps import register_step, start_shadow_step, train_step


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-dir", default=os.getenv("REGISTRY_DIR", "model_registry"))
    parser.add_argument("--model-name", default=os.getenv("MODEL_NAME", "breast-cancer-classifier"))
    parser.add_argument("--serving-url", default=os.getenv("SERVING_URL", "http://localhost:8000"))
    parser.add_argument("--state-file", default=os.getenv("ROUTER_STATE_FILE"))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    state_file = args.state_file or str(Path(args.registry_dir) / "router_state.json")
    with tempfile.TemporaryDirectory(prefix="retrain-") as work_dir:
        trained = train_step(work_dir)
        print("[1/3] train     :", json.dumps(trained["metrics"], sort_keys=True))
        registered = register_step(
            trained, args.registry_dir, args.model_name, os.getenv("MLFLOW_TRACKING_URI"),
            database_url=os.getenv("DATABASE_URL"),
        )
        print("[2/3] register  :", json.dumps(registered, sort_keys=True))
    shadow = start_shadow_step(
        registered, args.serving_url, os.getenv("ADMIN_TOKEN"),
        None if os.getenv("DATABASE_URL") else state_file,  # shared mode does not read it
    )
    print("[3/3] shadow    :", json.dumps(shadow, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
