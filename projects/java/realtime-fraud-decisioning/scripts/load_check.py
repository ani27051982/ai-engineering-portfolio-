# Author: Animesh Kumar Dubey

"""Small local load check for the scoring endpoint, standard library only.

Sends N synthetic transactions from a thread pool against a running service, then prints
client side latency percentiles, throughput, and the service's own in-process /v1/stats.
This is a smoke level check on one machine, not a benchmark.

Usage:
    python3 scripts/load_check.py --requests 5000 --concurrency 16 --url http://localhost:8080
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# Local service: never route through an HTTP proxy from the environment.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

CATEGORIES = ["grocery", "restaurant", "fuel", "travel", "electronics", "digital_goods", "gift_cards"]
COUNTRIES = ["US", "US", "US", "GB", "DE", "FR", "IN"]


def make_tx(i: int, rng: random.Random, run_id: str) -> dict:
    ts = datetime(2026, 12, 1, tzinfo=timezone.utc) + timedelta(seconds=i * 7)
    return {
        "transactionId": f"load-{run_id}-{i}",
        "accountId": f"load-acct-{rng.randint(1, 500)}",
        "amount": round(rng.lognormvariate(3.6, 1.0) + 0.01, 2),
        "currency": "USD",
        "merchantCategory": rng.choice(CATEGORIES),
        "country": rng.choice(COUNTRIES),
        "deviceId": f"dev-{rng.randint(1, 3)}",
        "timestamp": ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def post(url: str, body: dict) -> float:
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    start = time.perf_counter()
    with OPENER.open(req, timeout=10) as resp:
        resp.read()
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
    return (time.perf_counter() - start) * 1000


def pct(sorted_values: list[float], p: float) -> float:
    idx = max(0, min(len(sorted_values) - 1, int(round(p / 100 * len(sorted_values))) - 1))
    return round(sorted_values[idx], 3)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--requests", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=16)
    parser.add_argument("--warmup", type=int, default=500)
    parser.add_argument("--seed", type=int, default=1)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    run_id = str(int(time.time()))
    score_url = args.url + "/v1/transactions/score"

    warm = [make_tx(i, rng, run_id + "w") for i in range(args.warmup)]
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(lambda b: post(score_url, b), warm))

    txs = [make_tx(i, rng, run_id) for i in range(args.requests)]
    started = time.perf_counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        latencies = sorted(pool.map(lambda b: post(score_url, b), txs))
    elapsed = time.perf_counter() - started

    with OPENER.open(args.url + "/v1/stats", timeout=10) as resp:
        server_stats = json.loads(resp.read())

    print(json.dumps({
        "requests": args.requests,
        "concurrency": args.concurrency,
        "warmup_requests": args.warmup,
        "wall_seconds": round(elapsed, 2),
        "throughput_rps": round(args.requests / elapsed, 1),
        "client_latency_ms": {
            "p50": pct(latencies, 50),
            "p95": pct(latencies, 95),
            "p99": pct(latencies, 99),
            "mean": round(statistics.fmean(latencies), 3),
        },
        "server_in_process_latency_ms": server_stats["latencyMs"],
        "server_decisions": server_stats["byDecision"],
    }, indent=2))


if __name__ == "__main__":
    main()
