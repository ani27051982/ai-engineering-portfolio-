# Author: Animesh Kumar Dubey

"""Small local load check for the scoring endpoint, standard library only.

Sends N synthetic transactions from a thread pool against a running service, then prints
client side latency percentiles, throughput, and the service's own in-process /v1/stats.
This is a smoke level check on one machine, not a benchmark.

Usage:
    python3 scripts/load_check.py --requests 5000 --concurrency 16 --url http://localhost:8080

Where the service wants a sign-in, the check signs in as the system demo-robot of the local realm. Through the
sign-in gateway of docker compose the URL ends in /api, and --rate has to stay below what the gateway lets one
system send (LIMIT_SYSTEM_RATE):
    python3 scripts/load_check.py --url http://localhost:8080/api --rate 300
"""

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

# Local service: never route through an HTTP proxy from the environment.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))
HEADERS = {"Content-Type": "application/json"}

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


def sign_in(url: str) -> None:
    """Signs in as the system demo-robot when the service answers 401. Its token lasts five minutes."""
    try:
        with OPENER.open(url + "/v1/me", timeout=10):
            return
    except urllib.error.HTTPError as refused:
        if refused.code != 401:
            raise
    realm = os.environ.get("OIDC_ISSUER_URI") or "http://localhost:8082/realms/fraud-decisioning"
    form = {"grant_type": "client_credentials", "client_id": "demo-robot",
            "client_secret": os.environ.get("DEMO_ROBOT_SECRET") or "local-demo-robot-secret"}
    with OPENER.open(f"{realm}/protocol/openid-connect/token", urllib.parse.urlencode(form).encode(), timeout=10) as r:
        HEADERS["Authorization"] = "Bearer " + json.load(r)["access_token"]


def post(url: str, body: dict, at: float = 0.0) -> float:
    time.sleep(max(0.0, at - time.perf_counter()))
    data = json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers=HEADERS, method="POST")
    start = time.perf_counter()
    with OPENER.open(req, timeout=10) as resp:
        resp.read()
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
    return (time.perf_counter() - start) * 1000


def starts(count: int, rate: float) -> list[float]:
    """When each request may leave, so that they come evenly at the wanted rate."""
    now = time.perf_counter()
    return [now + i / rate if rate else 0.0 for i in range(count)]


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
    parser.add_argument("--rate", type=float, default=0, help="requests a second; 0 is as fast as possible")
    args = parser.parse_args()
    sign_in(args.url)

    rng = random.Random(args.seed)
    run_id = str(int(time.time()))
    score_url = args.url + "/v1/transactions/score"

    warm = [make_tx(i, rng, run_id + "w") for i in range(args.warmup)]
    with ThreadPoolExecutor(args.concurrency) as pool:
        list(pool.map(lambda b, at: post(score_url, b, at), warm, starts(args.warmup, args.rate)))

    txs = [make_tx(i, rng, run_id) for i in range(args.requests)]
    started = time.perf_counter()
    with ThreadPoolExecutor(args.concurrency) as pool:
        latencies = sorted(pool.map(lambda b, at: post(score_url, b, at), txs, starts(args.requests, args.rate)))
    elapsed = time.perf_counter() - started

    with OPENER.open(urllib.request.Request(args.url + "/v1/stats", headers=HEADERS), timeout=10) as resp:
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
