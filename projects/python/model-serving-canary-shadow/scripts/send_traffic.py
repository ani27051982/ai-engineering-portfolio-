# Author: Animesh Kumar Dubey

"""Send sample traffic to a running gateway so the comparison report has data.

Usage:
    python -m scripts.send_traffic --n 300 [--base-url http://localhost:8000]
    # round robin over two replicas
    python -m scripts.send_traffic --base-url http://localhost:8000 --base-url http://localhost:8001
"""

from __future__ import annotations

import argparse
from collections import Counter

import httpx
from sklearn.datasets import load_breast_cancer


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", action="append", default=None,
                        help="gateway URL; repeat to spread requests round robin")
    parser.add_argument("--n", type=int, default=300)
    parser.add_argument("--prefix", default="caller", help="request_id prefix")
    args = parser.parse_args(argv)

    X, _ = load_breast_cancer(return_X_y=True)
    routes: Counter[str] = Counter()
    versions: Counter[str] = Counter()
    urls = args.base_url or ["http://localhost:8000"]
    clients = [httpx.Client(base_url=url, timeout=10) for url in urls]
    try:
        for i in range(args.n):
            row = X[i % len(X)]
            client = clients[i % len(clients)]
            resp = client.post(
                "/predict",
                json={"features": [float(v) for v in row], "request_id": f"{args.prefix}-{i}"},
            )
            resp.raise_for_status()
            body = resp.json()
            routes[body["route"]] += 1
            versions[body["model_version"]] += 1
    finally:
        for client in clients:
            client.close()
    print(f"sent {args.n} requests" + (f" over {len(urls)} gateways" if len(urls) > 1 else ""))
    print("routes:", dict(routes))
    print("served by:", dict(versions))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
