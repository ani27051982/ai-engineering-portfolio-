# Dumps the Python build's top-10 rankings (hybrid, bm25, dense) for every golden question, so the Java
# regression test PythonParityTest can check that both implementations rank the shared corpus identically.
# Run it with the Python project's own virtualenv; it only reads that project:
#   PYTHONDONTWRITEBYTECODE=1 ../../python/regulated-docs-rag-assistant/.venv/bin/python \
#     scripts/python_parity_dump.py ../../python/regulated-docs-rag-assistant \
#     src/test/resources/golden/python_rankings.json
#
# Author: Animesh Kumar Dubey
import json
import sys
from pathlib import Path


def main() -> int:
    if len(sys.argv) != 3:
        print("usage: python_parity_dump.py <python project dir> <output json>", file=sys.stderr)
        return 2
    project, out = Path(sys.argv[1]).resolve(), Path(sys.argv[2])
    sys.path.insert(0, str(project))
    from regrag.config import load_settings
    from regrag.evaluation import build_eval_assistant

    assistant = build_eval_assistant(load_settings(), "good")
    rankings = {}
    with open(project / "data" / "eval" / "golden.jsonl", encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            item = json.loads(line)
            per_mode = {}
            for mode in ("hybrid", "bm25", "dense"):
                try:
                    found = assistant.search(item["question"], k=10, mode=mode, as_of=item.get("as_of"))
                except Exception:  # personal data: the Python search refuses, Java skips the item too
                    per_mode = None
                    break
                per_mode[mode] = [r["chunk_id"] for r in found["results"]]
            if per_mode is not None:
                rankings[item["id"]] = per_mode
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(rankings, indent=1, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {len(rankings)} items to {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
