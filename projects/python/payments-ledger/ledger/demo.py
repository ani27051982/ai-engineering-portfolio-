# End-to-end demo: seeds fictional merchants, runs synthetic payments through the HTTP API
# with client retries that reuse their Idempotency-Keys, refunds some, reconciles two
# processor settlement files and prints the trial balance and the reconciliation reports.
#
# Author: Animesh Kumar Dubey

"""Usage::

    python -m ledger.demo                      # in process, memory store, seeded and reproducible
    python -m ledger.demo --base-url http://localhost:8000   # against a running API (Postgres...)
    python -m ledger.demo --write-data data    # regenerate the committed sample settlement files

In process, ids come from a seeded generator and time from a ticking clock that starts at
2026-12-14T09:00:00Z, so two runs print exactly the same thing; the regression tests pin that
output. Against a live server, ids and times are real, so the settlement files are written to
``out/`` and only the counts are comparable.

The merchants, customers and processor are invented; nothing here touches a real card network.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import time
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from .money import format_minor

MERCHANTS = (
    # id, name, fee_bps, fee_fixed, home currency (fictional organisations)
    ("acme-books", "Acme Fictional Books", 290, 30, "USD"),
    ("nimbus-cafe", "Nimbus Cafe (fictional)", 250, 25, "EUR"),
    ("orbit-games", "Orbit Games Studio (fictional)", 340, 0, "GBP"),
    ("zephyr-travel", "Zephyr Travel Desk (fictional)", 199, 500, "INR"),
)
DEMO_EPOCH = datetime(2026, 12, 14, 9, 0, tzinfo=UTC)
SETTLED_AT = ("2026-12-15T23:00:00Z", "2026-12-16T23:00:00Z")
HEADER = "processor_ref,payment_id,amount,currency,status,settled_at\n"


@dataclass
class DemoStats:
    requests: int = 0
    simulated_timeouts: int = 0
    replays: int = 0
    conflicts_409: int = 0
    key_reused_422: int = 0
    payment_latency_ms: list[float] = field(default_factory=list)


class DemoClient:
    """Thin wrapper over an httpx-style client (httpx.Client or FastAPI's TestClient)."""

    def __init__(self, http: Any, tag: str) -> None:
        self.http = http
        self.tag = tag
        self.stats = DemoStats()
        self._n = 0

    def key(self, name: str) -> str:
        return f"demo-{self.tag}-{name}"

    def post(
        self,
        path: str,
        name: str,
        body: Any = None,
        *,
        content: bytes | None = None,
        content_type: str | None = None,
        lost_responses: int = 0,
    ) -> Any:
        """POST with an Idempotency-Key. ``lost_responses`` simulates client timeouts: the
        request reaches the server but the client never sees the answer and retries with
        the SAME key, so only the first attempt has an effect."""
        headers = {"Idempotency-Key": self.key(name)}
        if content_type:
            headers["Content-Type"] = content_type
        response = None
        for attempt in range(lost_responses + 1):
            self._n += 1
            headers["X-Request-ID"] = f"demo-{self.tag}-{self._n}"
            start = time.perf_counter()
            if content is not None:
                response = self.http.post(path, content=content, headers=headers)
            else:
                response = self.http.post(path, json=body, headers=headers)
            elapsed = (time.perf_counter() - start) * 1000
            self.stats.requests += 1
            if path == "/v1/payments" and attempt == 0:
                self.stats.payment_latency_ms.append(elapsed)
            if response.headers.get("Idempotent-Replayed") == "true":
                self.stats.replays += 1
            if response.status_code == 409:
                self.stats.conflicts_409 += 1
            if response.status_code == 422 and response.json().get("code") == "idempotency_key_reused":
                self.stats.key_reused_422 += 1
            if attempt < lost_responses:
                self.stats.simulated_timeouts += 1
        return response

    def get(self, path: str, **params: Any) -> Any:
        self.stats.requests += 1
        response = self.http.get(path, params=params or None)
        response.raise_for_status()
        return response.json()


def sign_in_if_asked(http: Any) -> bool:
    """An API with sign-in answers 401. The demo then signs in as the test system
    ``demo-robot``, which only the realm for one computer has (sign-in/realm-local.json)."""
    if http.get("/v1/me").status_code != 401:
        return False
    import os

    import httpx

    realm = os.getenv("OIDC_ISSUER_URI") or "http://localhost:8082/realms/payments-ledger-python"
    secret = os.getenv("DEMO_ROBOT_SECRET") or "local-demo-robot-secret"
    answer = httpx.post(
        f"{realm}/protocol/openid-connect/token",
        data={"grant_type": "client_credentials"},
        auth=("demo-robot", secret),
        timeout=10.0,
    )
    http.headers["Authorization"] = f"Bearer {_expect(answer, 200)['access_token']}"
    return True


def _expect(response: Any, *codes: int) -> dict[str, Any]:
    if response.status_code not in codes:
        raise RuntimeError(f"unexpected {response.status_code}: {response.text[:300]}")
    return response.json()


def run_demo(http: Any, *, seed: int = 42, payments: int = 200, tag: str | None = None) -> dict[str, Any]:
    rng = random.Random(seed)
    client = DemoClient(http, tag or f"s{seed}")
    started = time.perf_counter()

    for merchant_id, name, bps, fixed, _ in MERCHANTS:
        r = client.post(
            "/v1/merchants",
            f"merchant-{merchant_id}",
            {"id": merchant_id, "name": name, "fee_bps": bps, "fee_fixed": fixed},
        )
        if r.status_code == 409 and r.json().get("code") == "already_exists":
            continue  # a previous demo run against the same database created it
        _expect(r, 201)

    created: list[dict[str, Any]] = []
    for i in range(payments):
        merchant_id, _, _, _, home = MERCHANTS[rng.randrange(len(MERCHANTS))]
        currency = home if rng.random() < 0.8 else rng.choice(("USD", "EUR", "GBP", "INR"))
        amount = rng.randrange(500, 250_000)
        customer = f"cust-{rng.randrange(1, 60):03d}"
        roll = rng.random()
        if roll < 0.04:
            customer = f"decline-{customer}"  # the simulated processor declines these
        elif roll < 0.05:
            amount = 6_000_000  # above the simulated processor's limit
        auto_capture = rng.random() < 0.25
        lost = 1 if rng.random() < 0.12 else 0
        lost += 1 if lost and rng.random() < 0.3 else 0
        body = {
            "merchant_id": merchant_id,
            "amount": amount,
            "currency": currency,
            "customer_ref": customer,
            "description": f"order {i:04d}",
            "capture": auto_capture,
        }
        created.append(_expect(client.post("/v1/payments", f"pay-{i}", body, lost_responses=lost), 201))

    # Captures (some partial), voids and refunds on the authorized payments.
    final: dict[str, dict[str, Any]] = {}
    for i, payment in enumerate(created):
        pid = payment["id"]
        if payment["state"] == "AUTHORIZED":
            roll = rng.random()
            lost = 1 if rng.random() < 0.1 else 0
            if roll < 0.72:
                amount = payment["amount"] if rng.random() < 0.85 else payment["amount"] - rng.randrange(1, 400)
                payment = _expect(
                    client.post(f"/v1/payments/{pid}/capture", f"capture-{i}", {"amount": amount}, lost_responses=lost),
                    200,
                )
            elif roll < 0.84:
                payment = _expect(client.post(f"/v1/payments/{pid}/void", f"void-{i}", {}, lost_responses=lost), 200)
        if payment["state"] == "CAPTURED":
            roll = rng.random()
            if roll < 0.12:
                part = payment["captured_amount"] // rng.choice((2, 3, 4))
                payment = _expect(
                    client.post(
                        f"/v1/payments/{pid}/refunds", f"refund-{i}-a", {"amount": part, "reason": "partial return"}
                    ),
                    201,
                )
                if rng.random() < 0.4:
                    rest = payment["captured_amount"] - payment["refunded_amount"]
                    payment = _expect(
                        client.post(
                            f"/v1/payments/{pid}/refunds", f"refund-{i}-b", {"amount": rest, "reason": "rest returned"}
                        ),
                        201,
                    )
            elif roll < 0.17:
                payment = _expect(
                    client.post(
                        f"/v1/payments/{pid}/refunds",
                        f"refund-{i}-a",
                        {"amount": payment["captured_amount"], "reason": "cancelled order"},
                        lost_responses=1,
                    ),
                    201,
                )
        final[pid] = payment

    # Two client mistakes the API must refuse without side effects.
    voided = next((p for p in final.values() if p["state"] == "VOIDED"), None)
    if voided is not None:  # a very short run may have voided nothing
        _expect(client.post(f"/v1/payments/{voided['id']}/capture", "capture-after-void", {}), 409)
    _expect(client.post("/v1/payments", "pay-0", {"merchant_id": "acme-books", "amount": 1, "currency": "USD"}), 422)

    # Settlement files, built from what the ledger holds.
    by_creation = list(final.values())
    day1, day2 = build_settlement_files(by_creation, rng)
    reports = []
    for n, data in enumerate((day1, day2), start=1):
        reports.append(
            _expect(
                client.post("/v1/reconciliations", f"recon-day{n}", content=data.encode(), content_type="text/csv"), 201
            )
        )
    # The same day 2 file again, under a new key: nothing changes, same report.
    again = _expect(
        client.post("/v1/reconciliations", "recon-day2-again", content=day2.encode(), content_type="text/csv"), 200
    )
    rerun_identical = again == reports[1]

    trial = client.get("/v1/ledger/trial-balance")
    states: dict[str, int] = {}
    for p in client.get("/v1/payments", limit=1000)["items"]:
        if p["id"] in final:
            states[p["state"]] = states.get(p["state"], 0) + 1
    elapsed = time.perf_counter() - started
    latencies = client.stats.payment_latency_ms
    return {
        "payments": len(created),
        "states": dict(sorted(states.items())),
        "requests": client.stats.requests,
        "simulated_timeouts": client.stats.simulated_timeouts,
        "idempotent_replays": client.stats.replays,
        "conflicts_409": client.stats.conflicts_409,
        "key_reused_422": client.stats.key_reused_422,
        "settlement_files": {"day1": day1, "day2": day2},
        "reports": reports,
        "rerun_identical": rerun_identical,
        "trial_balance": trial,
        "timing": {
            "elapsed_s": round(elapsed, 3),
            "payment_create_p50_ms": round(statistics.median(latencies), 2) if latencies else None,
            "payment_create_p95_ms": round(statistics.quantiles(latencies, n=20)[18], 2)
            if len(latencies) > 20
            else None,
        },
    }


def build_settlement_files(payments: list[dict[str, Any]], rng: random.Random) -> tuple[str, str]:
    """Two processor files with every reconciliation outcome. Day 1 settles the first
    captured payments; day 2 settles most of the rest and adds deliberate problems: wrong
    amounts, wrong currencies, unknown and uncaptured payments, duplicates and lines that
    day 1 already settled. A few captured payments are left out (missing_in_file)."""
    captured = [p for p in payments if p["captured_amount"] > 0]
    uncaptured = [p for p in payments if p["captured_amount"] == 0 and p["state"] == "VOIDED"]

    def line(
        p: dict[str, Any], amount: int | None = None, currency: str | None = None, day: int = 1, with_id: bool = True
    ) -> str:
        return (
            f"{p['processor_ref'] or ''},{p['id'] if with_id else ''},"
            f"{p['captured_amount'] if amount is None else amount},{currency or p['currency']},SETTLED,"
            f"{SETTLED_AT[day - 1]}\n"
        )

    first, rest = captured[:25], captured[25:]
    day1 = HEADER + "".join(line(p) for p in first)
    left_out = rest[-5:]
    rest = rest[:-5]
    lines = []
    for n, p in enumerate(rest):
        if n % 17 == 3:
            lines.append(line(p, amount=p["captured_amount"] + rng.choice((-100, -1, 1, 250)), day=2))
        elif n % 29 == 7:
            other = next(c for c in ("EUR", "GBP", "USD", "INR") if c != p["currency"])
            lines.append(line(p, currency=other, day=2))
        elif n % 23 == 5:
            lines.append(line(p, day=2, with_id=False))  # matched by processor_ref only
        else:
            lines.append(line(p, day=2))
    lines += [lines[n] for n in (1, 6) if n < len(lines)]  # duplicates of lines already in this file
    for p in first[:3]:  # settled yesterday already
        lines.append(line(p, day=2))
    for n in range(2):  # payments the ledger never saw (fictional ids)
        ghost = str(uuid.UUID(int=rng.getrandbits(128), version=4))
        lines.append(f"psp_unknown{n:05d},{ghost},{rng.randrange(1000, 9000)},USD,SETTLED,{SETTLED_AT[1]}\n")
    for p in uncaptured[:1]:  # voided: authorized but never captured
        lines.append(line(p, amount=p["amount"], day=2))
    rng.shuffle(lines)
    _ = left_out  # documented: these stay out of both files and show up as missing_in_file
    return day1, HEADER + "".join(lines)


def print_report(result: dict[str, Any]) -> None:
    print(f"payments: {result['payments']}  states: {json.dumps(result['states'])}")
    print(
        f"requests: {result['requests']}  simulated client timeouts: {result['simulated_timeouts']}  "
        f"idempotent replays: {result['idempotent_replays']}  409s: {result['conflicts_409']}  "
        f"422 key reused: {result['key_reused_422']}"
    )
    for n, report in enumerate(result["reports"], start=1):
        print(
            f"reconciliation day {n}: {report['row_count']} file rows, "
            f"{report['settlement_transaction_count']} settled, summary {json.dumps(report['summary'])}"
        )
        print("  settled amounts: " + ", ".join(format_minor(v, k) for k, v in report["settled_amounts"].items()))
    print(f"re-running the day 2 file returned the identical report: {result['rerun_identical']}")
    tb = result["trial_balance"]
    print(f"trial balance: balanced={tb['balanced']}  ledger transactions={tb['transaction_count']}")
    for cur in tb["currencies"]:
        print(
            f"  {cur['currency']}: debits {format_minor(cur['total_debits'], cur['currency'])} = "
            f"credits {format_minor(cur['total_credits'], cur['currency'])}  balanced={cur['balanced']}"
        )
        for a in cur["accounts"]:
            side = (
                f"Dr {format_minor(a['debit_balance'], cur['currency'])}"
                if a["debit_balance"]
                else f"Cr {format_minor(a['credit_balance'], cur['currency'])}"
            )
            print(f"      {a['code']:<22} {side}")
    t = result["timing"]
    print(
        f"timing: {t['elapsed_s']} s total, POST /v1/payments p50 {t['payment_create_p50_ms']} ms, "
        f"p95 {t['payment_create_p95_ms']} ms"
    )


def in_process_client(seed: int) -> tuple[Any, Any]:
    """A TestClient over a fresh in-memory app with seeded ids and a ticking clock."""
    import warnings

    # Starlette warns that its TestClient will move to httpx2; the in-process demo only
    # uses it as a transport, so the warning is noise in the printed report.
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        from fastapi.testclient import TestClient

    from .api import build_runtime, create_app
    from .config import Settings
    from .ids import IdGenerator, TickingClock
    from .store.memory import MemoryStore

    settings = Settings(outbox_relay_enabled=False, replica_id="demo")
    runtime = build_runtime(
        settings,
        store=MemoryStore(),
        ids=IdGenerator(seed),
        clock=TickingClock(DEMO_EPOCH, timedelta(milliseconds=250)),
    )
    return TestClient(create_app(runtime, start_relay=False)), runtime


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", help="run against a live API instead of in process")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--payments", type=int, default=200)
    parser.add_argument("--write-data", type=Path, help="write the settlement files to this folder")
    parser.add_argument("--json", type=Path, help="write the full result as JSON")
    args = parser.parse_args(argv)
    if args.payments < 1:
        parser.error("--payments must be at least 1")
    import logging
    import os

    from .logging_setup import configure_logging

    configure_logging(level=os.getenv("LOG_LEVEL", "WARNING"))
    logging.getLogger("httpx").setLevel(logging.WARNING)
    runtime = None
    if args.base_url:
        import httpx

        http = httpx.Client(base_url=args.base_url, timeout=30.0)
        sign_in_if_asked(http)
        tag = f"s{args.seed}-{uuid.uuid4().hex[:8]}"  # fresh keys per live run
        out_dir = args.write_data or Path("out")
    else:
        http, runtime = in_process_client(args.seed)
        tag = None
        out_dir = args.write_data
    result = run_demo(http, seed=args.seed, payments=args.payments, tag=tag)
    if runtime is not None:
        published = runtime.relay.drain()
        statements = {m[0]: runtime.service.statements(m[0]) for m in MERCHANTS}
        result["outbox_published"] = published
        result["statements"] = statements
    print_report(result)
    if runtime is not None:
        print(f"outbox events relayed to the statement projection: {result['outbox_published']}")
        for merchant_id, rows in result["statements"].items():
            for row in rows:
                print(
                    f"  statement {merchant_id} {row['currency']} {row['day']}: captured "
                    f"{format_minor(row['captured_amount'], row['currency'])}, fees "
                    f"{format_minor(row['fees'], row['currency'])}, refunded "
                    f"{format_minor(row['refunded_amount'], row['currency'])}, net payable "
                    f"{format_minor(row['net_payable'], row['currency'])}"
                )
    if out_dir:
        out_dir.mkdir(parents=True, exist_ok=True)
        for name, text in result["settlement_files"].items():
            (out_dir / f"settlement-{name}.csv").write_text(text, encoding="utf-8")
        print(f"settlement files written to {out_dir}/")
    if args.json:
        args.json.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return 0 if result["trial_balance"]["balanced"] and result["rerun_identical"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
