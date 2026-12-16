"""Train two classifier versions and register them as v1 (production) and v2.

Usage:
    python -m scripts.train [--registry-dir model_registry] [--model-name NAME]
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path

from app.registry import build_registry
from app.training import bootstrap, sample_rows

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
    args = parser.parse_args(argv)

    registry = build_registry(args.registry_dir, args.model_name, os.getenv("MLFLOW_TRACKING_URI"))
    for mv in bootstrap(registry):
        print(f"registered {mv.version}: {mv.description}")
        print("  offline metrics:", json.dumps(mv.metrics, sort_keys=True))
    print("production version:", registry.get_production())

    if args.write_example:
        EXAMPLES_DIR.mkdir(exist_ok=True)
        payload = {"features": sample_rows(1)[0]}
        (EXAMPLES_DIR / "predict_request.json").write_text(json.dumps(payload, indent=2) + "\n")
        print("wrote", EXAMPLES_DIR / "predict_request.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
