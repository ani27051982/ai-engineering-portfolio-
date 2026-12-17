# A deterministic stand-in for a card processor, labelled as such. It is the only processor
# here; a real one would sit behind the same small interface.
#
# Author: Animesh Kumar Dubey

"""Simulated processor (stand-in): approves everything except a customer reference that
contains "decline" (reason ``card_declined``) or an amount above ``max_amount`` minor units
(reason ``amount_over_limit``). The processor reference is derived from the payment id, so
the same payment always gets the same reference and a settlement file can be rebuilt. The
Java implementation uses the same rules and the same reference function."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from typing import Protocol

STAND_IN_LABEL = "simulated-processor (deterministic stand-in, no real card network)"


@dataclass(frozen=True)
class Authorization:
    approved: bool
    processor_ref: str | None = None
    decline_reason: str | None = None


class PaymentProcessor(Protocol):
    def authorize(self, payment_id: str, amount: int, currency: str, customer_ref: str) -> Authorization: ...


def processor_ref(payment_id: str) -> str:
    return "psp_" + hashlib.sha256(f"psp|{payment_id}".encode()).hexdigest()[:16]


class SimulatedProcessor:
    label = STAND_IN_LABEL

    def __init__(self, max_amount: int) -> None:
        self.max_amount = max_amount

    def authorize(self, payment_id: str, amount: int, currency: str, customer_ref: str) -> Authorization:
        if "decline" in (customer_ref or "").lower():
            return Authorization(False, decline_reason="card_declined")
        if amount > self.max_amount:
            return Authorization(False, decline_reason="amount_over_limit")
        return Authorization(True, processor_ref=processor_ref(payment_id))
