# Demo client for the payments ledger: seeds three fictional merchants, sends about 200 synthetic payments over
# HTTP with client retries that reuse the same Idempotency-Key (simulated timeouts and impatient double sends),
# captures, voids and refunds some of them, uploads a settlement file, and prints the trial balance and the
# reconciliation report. Standard library only. Everything it sends is synthetic.
#
# Usage: python3 scripts/demo.py [--url http://localhost:8080] [--payments 200] [--seed 7] [--out DIR]
# Against docker compose: --url http://localhost:8080/api. An API with sign-in answers 401; the demo then signs in as
# the test system demo-robot, which only the realm for one computer has (sign-in/realm-local.json).
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# Local service: never route through an HTTP proxy from the environment.
OPENER = urllib.request.build_opener(urllib.request.ProxyHandler({}))

MERCHANTS = [
    {"id": "blue-heron-books", "name": "Blue Heron Books", "fee_bps": 290, "fee_fixed": 30},
    {"id": "cobalt-cycles", "name": "Cobalt Cycles", "fee_bps": 250, "fee_fixed": 25},
    {"id": "juniper-tea", "name": "Juniper Tea House", "fee_bps": 199, "fee_fixed": 0},
]
# Sent with every request once the demo has signed in.
HEADERS: dict[str, str] = {}
CURRENCIES = ["USD", "USD", "EUR", "GBP", "INR"]


class Stats:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.counts: Counter[str] = Counter()
        self.latency_ms: list[float] = []

    def add(self, name: str, n: int = 1) -> None:
        with self.lock:
            self.counts[name] += n

    def timing(self, ms: float) -> None:
        with self.lock:
            self.latency_ms.append(ms)


def call(base: str, method: str, path: str, body=None, key: str | None = None,
         content_type: str = "application/json", stats: Stats | None = None):
    data = None
    if body is not None:
        data = body.encode() if isinstance(body, str) else json.dumps(body).encode()
    req = urllib.request.Request(base + path, data=data, method=method, headers=HEADERS)
    if data is not None:
        req.add_header("Content-Type", content_type)
    if key:
        req.add_header("Idempotency-Key", key)
    if content_type == "text/csv":
        req.add_header("X-File-Name", "demo-settlement.csv")
    start = time.perf_counter()
    try:
        with OPENER.open(req, timeout=20) as resp:
            status, headers, raw = resp.status, resp.headers, resp.read()
    except urllib.error.HTTPError as e:
        status, headers, raw = e.code, e.headers, e.read()
    if stats is not None and method == "POST" and path == "/v1/payments":
        stats.timing((time.perf_counter() - start) * 1000)
    if stats is not None:
        stats.add("http_requests")
    replayed = (headers.get("Idempotent-Replayed") or "").lower() == "true"
    return status, replayed, (json.loads(raw) if raw else None)


def sign_in_if_asked(base: str) -> int:
    """The status of a question that every signed-in caller may ask."""
    status, _, _ = call(base, "GET", "/v1/me")
    if status != 401:
        return status
    realm = os.environ.get("OIDC_ISSUER_URI") or "http://localhost:8082/realms/payments-ledger-java"
    form = {"grant_type": "client_credentials", "client_id": "demo-robot",
            "client_secret": os.environ.get("DEMO_ROBOT_SECRET") or "local-demo-robot-secret"}
    with OPENER.open(f"{realm}/protocol/openid-connect/token", urllib.parse.urlencode(form).encode(), timeout=10) as r:
        HEADERS["Authorization"] = "Bearer " + json.load(r)["access_token"]
    return call(base, "GET", "/v1/me")[0]


def idempotent_post(base: str, path: str, body, key: str, rng: random.Random, stats: Stats,
                    lose_rate: float, double_rate: float):
    """POST like a careful client: on a lost response retry with the same key; on 409 in progress wait and retry."""
    if rng.random() < double_rate:
        # Impatient client: the same request twice at once. One runs; the other replays or gets 409.
        stats.add("double_sends")
        with ThreadPoolExecutor(2) as pool:
            a, b = pool.map(lambda _: call(base, "POST", path, body, key, stats=stats), range(2))
        for r in (a, b):
            if r[0] == 409 and r[2] and r[2].get("code") == "request_in_progress":
                stats.add("in_progress_409")
            elif r[1]:
                stats.add("replays_seen")
    elif rng.random() < lose_rate:
        # Simulated client timeout: the server did the work, the client never saw the answer.
        call(base, "POST", path, body, key, stats=stats)
        stats.add("lost_responses")
    for attempt in range(10):
        status, replayed, payload = call(base, "POST", path, body, key, stats=stats)
        if status == 409 and payload and payload.get("code") == "request_in_progress":
            stats.add("in_progress_409")
            time.sleep(0.05 * (attempt + 1))
            continue
        if replayed:
            stats.add("replays_seen")
        return status, replayed, payload
    raise RuntimeError(f"{path} key {key} still in progress after 10 tries")


def statement_events(base: str) -> int:
    """Payment events counted in the demo merchants' statements (built by the statements consumer)."""
    total = 0
    for m in MERCHANTS:
        status, _, body = call(base, "GET", f"/v1/merchants/{m['id']}/statements")
        if status == 200:
            total += sum(s["events"] for s in body["items"])
    return total


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--url", default="http://localhost:8080")
    ap.add_argument("--payments", type=int, default=200)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--run-id", default=None, help="prefix for idempotency keys (default: time based)")
    ap.add_argument("--lose-rate", type=float, default=0.15)
    ap.add_argument("--double-rate", type=float, default=0.05)
    ap.add_argument("--out", default=None, help="directory for the settlement file and the JSON summary")
    args = ap.parse_args()
    base = args.url.rstrip("/")
    rng = random.Random(args.seed)
    run = args.run_id or f"demo-{int(time.time())}"
    stats = Stats()
    started = time.perf_counter()

    status = sign_in_if_asked(base)
    if status != 200:
        print(f"service at {base} is not ready: {status}", file=sys.stderr)
        return 1
    _, _, before = call(base, "GET", "/v1/stats")
    events_before = statement_events(base)

    print(f"== 1. Merchants ({run})")
    for m in MERCHANTS:
        status, replayed, body = idempotent_post(base, "/v1/merchants", m, f"{run}-merchant-{m['id']}", rng,
                                                 stats, 0.0, 0.0)
        if status == 409:
            status, _, body = call(base, "GET", f"/v1/merchants/{m['id']}")
            print(f"   {m['id']}: already there")
        else:
            print(f"   {m['id']}: {status} fee {m['fee_bps']} bps + {m['fee_fixed']}")

    print(f"== 2. {args.payments} payments with retries")
    payments = []
    for i in range(args.payments):
        merchant = rng.choice(MERCHANTS)["id"]
        currency = rng.choice(CURRENCIES)
        amount = max(100, int(rng.lognormvariate(8.3, 1.0)))
        if rng.random() < 0.02:
            amount = 6_000_000  # over the simulated processor's limit: declined, payment FAILED
        capture_now = rng.random() < 0.6
        body = {"merchant_id": merchant, "amount": amount, "currency": currency,
                "customer_ref": f"cust-{rng.randint(1, 60):03d}", "description": f"demo order {i}",
                "capture": capture_now}
        status, _, p = idempotent_post(base, "/v1/payments", body, f"{run}-pay-{i}", rng, stats,
                                       args.lose_rate, args.double_rate)
        if status != 201:
            raise RuntimeError(f"payment {i}: {status} {p}")
        payments.append(p)

    print("== 3. Captures, voids, refunds and one illegal move")
    for i, p in enumerate(payments):
        if p["state"] == "AUTHORIZED":
            roll = rng.random()
            if roll < 0.7:
                amount = p["amount"] if rng.random() < 0.8 else p["amount"] // 2
                _, _, p2 = idempotent_post(base, f"/v1/payments/{p['id']}/capture", {"amount": amount},
                                           f"{run}-cap-{i}", rng, stats, args.lose_rate, args.double_rate)
                payments[i] = p2
            elif roll < 0.9:
                _, _, p2 = idempotent_post(base, f"/v1/payments/{p['id']}/void", {}, f"{run}-void-{i}", rng, stats,
                                           args.lose_rate, args.double_rate)
                payments[i] = p2
    captured = [p for p in payments if p["state"] == "CAPTURED"]
    for j, p in enumerate(rng.sample(captured, k=min(20, len(captured) // 3))):
        amount = p["captured_amount"] if j % 2 == 0 else max(1, p["captured_amount"] // 3)
        status, _, _ = idempotent_post(base, f"/v1/payments/{p['id']}/refunds",
                                       {"amount": amount, "reason": "customer return"}, f"{run}-refund-{j}", rng,
                                       stats, args.lose_rate, args.double_rate)
        if status != 201:
            raise RuntimeError(f"refund {p['id']}: {status}")
    voided = next((p for p in payments if p["state"] == "VOIDED"), None)
    if voided:
        status, _, problem = call(base, "POST", f"/v1/payments/{voided['id']}/capture", {}, f"{run}-illegal",
                                  stats=stats)
        print(f"   capture of a voided payment: {status} {problem.get('code')} "
              f"({problem.get('from_state')} -> {problem.get('to_state')})")

    # Fresh state from the service for the settlement file.
    final = [call(base, "GET", f"/v1/payments/{p['id']}")[2] for p in payments]
    states = Counter(p["state"] for p in final)
    print("   states: " + ", ".join(f"{k} {v}" for k, v in sorted(states.items())))

    print("== 4. Settlement file and reconciliation")
    settle = [p for p in final if p["state"] == "CAPTURED"]
    rng.shuffle(settle)
    left_out = settle[:2]                    # missing_in_file
    lines = ["processor_ref,payment_id,amount,currency,status,settled_at"]
    for k, p in enumerate(settle[2:]):
        amount, currency, pid = p["captured_amount"], p["currency"], p["id"]
        if k == 0:
            amount += 100                      # amount_mismatch
        elif k == 1:
            currency = "EUR" if currency != "EUR" else "USD"  # currency_mismatch
        elif k == 2:
            pid = ""                           # matched by processor_ref only
        lines.append(f"{p['processor_ref']},{pid},{amount},{currency},SETTLED,2026-12-17T06:00:00Z")
        if k == 3:
            lines.append(lines[-1])            # duplicate_in_file
    refunded = next((p for p in final if p["state"] in ("REFUNDED", "PARTIALLY_REFUNDED")), None)
    if refunded:                               # refunded payments are not settled: missing_in_ledger
        lines.append(f"{refunded['processor_ref']},{refunded['id']},{refunded['captured_amount']},"
                     f"{refunded['currency']},SETTLED,2026-12-17T06:00:00Z")
    lines.append("psp_ffffffffffffffff,pay_ffffffffffffffffffffffff,4100,USD,SETTLED,2026-12-17T06:00:00Z")
    csv = "\n".join(lines) + "\n"
    if args.out:
        Path(args.out).mkdir(parents=True, exist_ok=True)
        Path(args.out, f"{run}-settlement.csv").write_text(csv)
    t0 = time.perf_counter()
    status, _, report = call(base, "POST", "/v1/reconciliations", csv, f"{run}-rec", "text/csv", stats)
    rec_ms = (time.perf_counter() - t0) * 1000
    status2, _, report2 = call(base, "POST", "/v1/reconciliations", csv, f"{run}-rec-again", "text/csv", stats)
    print(f"   {len(lines) - 1} rows, first upload {status} in {rec_ms:.0f} ms, same file again {status2} "
          f"(same report: {report2['id'] == report['id'] and report2['summary'] == report['summary']})")
    # Next day's file repeats one payment that is already settled.
    m = next((r for r in report["rows"] if r["outcome"] == "matched"), None)
    already = 0
    if m:
        day2 = (lines[0] + "\n" + f"{m['processor_ref']},{m['payment_id']},{m['file_amount']},"
                f"{m['file_currency']},SETTLED,2026-12-18T06:00:00Z\n")
        _, _, report3 = call(base, "POST", "/v1/reconciliations", day2, f"{run}-rec-day2", "text/csv", stats)
        already = report3["summary"]["already_settled"]
    print(f"   next day's file: {already} already_settled")
    for outcome, n in report["summary"].items():
        print(f"   {outcome:<18} {n}")
    print("   settled: " + ", ".join(f"{c} {a}" for c, a in report["settled_by_currency"].items()))

    print("== 5. Trial balance")
    _, _, tb = call(base, "GET", "/v1/ledger/trial-balance")
    for c in tb["currencies"]:
        print(f"   {c['currency']}: debits {c['total_debits']} credits {c['total_credits']} "
              f"balanced {c['balanced']}")
    print(f"   balanced overall: {tb['balanced']}")

    print("== 6. Merchant statements (outbox relay, then the statements consumer)")
    # Count events after reconciliation: settlement adds a SETTLED transition to every matched payment.
    expected = sum(len(call(base, "GET", f"/v1/payments/{p['id']}")[2]["history"]) for p in payments)
    t0 = time.perf_counter()
    applied = statement_events(base) - events_before
    while applied < expected and time.perf_counter() - t0 < 60:
        time.sleep(0.2)
        applied = statement_events(base) - events_before
    lag_s = time.perf_counter() - t0
    print(f"   {applied} of {expected} payment events applied ({lag_s:.1f} s after the last request)")

    _, _, after = call(base, "GET", "/v1/stats")
    created = sum(after["payments_by_state"].values()) - sum(before["payments_by_state"].values())
    lat = sorted(stats.latency_ms)
    summary = {
        "run_id": run,
        "payments_requested": args.payments,
        "payments_created": created,
        "ledger_transactions_added": after["ledger_transactions"] - before["ledger_transactions"],
        "http_requests": stats.counts["http_requests"],
        "lost_responses_retried": stats.counts["lost_responses"],
        "double_sends": stats.counts["double_sends"],
        "replays_seen_by_client": stats.counts["replays_seen"],
        "in_progress_409_seen": stats.counts["in_progress_409"],
        "server_replays": after["idempotent_replays"] - before["idempotent_replays"],
        "states": dict(sorted(states.items())),
        "reconciliation": report["summary"],
        "reconciliation_ms": round(rec_ms, 1),
        "settlement_rows": len(lines) - 1,
        "next_day_already_settled": already,
        "trial_balance_balanced": tb["balanced"],
        "payment_events": expected,
        "statement_events_applied": applied,
        "statements_caught_up_seconds": round(lag_s, 2),
        "post_payment_latency_ms": {"p50": round(statistics.median(lat), 2),
                                    "p95": round(lat[int(0.95 * (len(lat) - 1))], 2),
                                    "max": round(lat[-1], 2), "samples": len(lat)},
        "wall_seconds": round(time.perf_counter() - started, 2),
        "backends": after["backends"],
    }
    print("== 7. Summary")
    print(json.dumps(summary, indent=2))
    if args.out:
        Path(args.out, f"{run}-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    ok = created == args.payments and tb["balanced"] and applied == expected
    print("OK: one payment per idempotency key, the ledger balances, statements caught up" if ok else "FAILED")
    return 0 if ok else 2


if __name__ == "__main__":
    sys.exit(main())
