# Regenerates tests/api_bodies.json from the real ledger API (run in process from the
# parent project), so the UI tests use the exact response shapes the API returns.
#
#     cd frontend && PYTHONPATH=.. python tests/make_fixtures.py
#
# Author: Animesh Kumar Dubey

from __future__ import annotations

import json
from pathlib import Path

from ledger.demo import in_process_client

OUT = Path(__file__).with_name("api_bodies.json")


def main() -> None:
    client, _ = in_process_client(seed=3)
    h = iter(f"fixture-{n}" for n in range(1000))

    def post(path, body=None, content=None):
        headers = {"Idempotency-Key": next(h)}
        if content is not None:
            headers["Content-Type"] = "text/csv"
            return client.post(path, content=content, headers=headers).json()
        return client.post(path, json=body or {}, headers=headers).json()

    post("/v1/merchants", {"id": "acme-books", "name": "Acme Fictional Books"})
    a = post(
        "/v1/payments",
        {"merchant_id": "acme-books", "amount": 10_000, "currency": "USD", "customer_ref": "cust-001", "capture": True},
    )
    post(f"/v1/payments/{a['id']}/refunds", {"amount": 2_500, "reason": "one item back"})
    b = post(
        "/v1/payments",
        {"merchant_id": "acme-books", "amount": 4_200, "currency": "EUR", "customer_ref": "cust-002", "capture": True},
    )
    post(
        "/v1/payments",
        {"merchant_id": "acme-books", "amount": 999, "currency": "USD", "customer_ref": "decline-cust-003"},
    )
    csv = (
        "processor_ref,payment_id,amount,currency,status,settled_at\n"
        f"{b['processor_ref']},{b['id']},4200,EUR,SETTLED,2026-12-16T23:00:00Z\n"
        f"{b['processor_ref']},{b['id']},4200,EUR,SETTLED,2026-12-16T23:00:00Z\n"
        "psp_unknown,,700,USD,SETTLED,2026-12-16\n"
    )
    report = post("/v1/reconciliations", content=csv.encode())
    payment = client.get(f"/v1/payments/{a['id']}").json()
    transactions = {tx: client.get(f"/v1/ledger/transactions/{tx}").json() for tx in payment["ledger_transaction_ids"]}
    tb = client.get("/v1/ledger/trial-balance").json()
    cash = next(x["account_id"] for x in tb["currencies"][1]["accounts"] if x["code"] == "cash:clearing")
    bodies = {
        "me": client.get("/v1/me").json(),
        "ready": client.get("/readyz").json(),
        "payments": client.get("/v1/payments").json(),
        "payment": payment,
        "transactions": transactions,
        "trial_balance": tb,
        "balance": client.get(f"/v1/accounts/{cash}/balance").json(),
        "postings": client.get(f"/v1/accounts/{cash}/postings", params={"limit": 50}).json(),
        "report": report,
        "csv": csv,
    }
    OUT.write_text(json.dumps(bodies, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
