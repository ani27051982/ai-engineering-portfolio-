# Unit tests for the pre-retrieval guards: personal data detection and redaction, requests for
# professional advice, and the out-of-scope lexicon.
#
# Author: Animesh Kumar Dubey

import pytest

from regrag.guard import asks_for_advice, detect_pii, iban_valid, in_scope, luhn_valid


def test_luhn_and_iban_checks():
    assert luhn_valid("4111111111111111") and not luhn_valid("4111111111111112")
    assert iban_valid("GB82 WEST 1234 5698 7654 32") and not iban_valid("GB00 WEST 1234 5698 7654 32")


@pytest.mark.parametrize("text, kind", [
    ("card 4111 1111 1111 1111 was declined", "CARD_NUMBER"),
    ("card 4111-1111-1111-1111", "CARD_NUMBER"),
    ("write to " + "@".join(["jane.doe", "example.org"]) + " about it", "EMAIL"),  # built at runtime
    ("my NI number is QQ 12 34 56 C", "NATIONAL_ID"),
    ("pay GB82 WEST 1234 5698 7654 32 now", "IBAN"),
    ("call +44 20 7946 0958 today", "PHONE"),
])
def test_detects_personal_data_and_redacts_it(text, kind):
    found = detect_pii(text)
    assert kind in found.kinds
    assert f"[REDACTED:{kind}]" in found.redacted


def test_does_not_flag_policy_numbers():
    for text in ("How long are records kept, 7 years or 5?", "Alerts with a score of 80 or above",
                 "a payment of 50,000 euros", "1234567890123", "version 2.0 from 2025-01-15"):
        assert not detect_pii(text).found, text


@pytest.mark.parametrize("q", ["Should we refund this customer?", "Is it legal to keep data for ten years?",
                               "Can you give me legal advice on the breach?", "Am I liable for the fraud?",
                               "Should I approve my customer's application?"])
def test_advice_requests(q):
    assert asks_for_advice(q)


def test_plain_policy_questions_are_not_advice():
    assert not asks_for_advice("Who must approve a relationship that needs enhanced due diligence?")


def test_scope():
    assert in_scope("How long are complaint files kept?")
    assert not in_scope("What is the best pasta recipe for dinner?")
