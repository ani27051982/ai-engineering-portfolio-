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


@pytest.mark.parametrize("text, kind, left", [
    ("card 4111 1111 1111 1111 12/27", "CARD_NUMBER", "card [REDACTED:CARD_NUMBER] 12/27"),
    ("customer 12345 4111 1111 1111 1111", "CARD_NUMBER", "customer 12345 [REDACTED:CARD_NUMBER]"),
    ("4111111111111111 123", "CARD_NUMBER", "[REDACTED:CARD_NUMBER] 123"),
    ("4111.1111.1111.1111", "CARD_NUMBER", "[REDACTED:CARD_NUMBER]"),
    ("ref 7 4111-1111-1111-1111", "CARD_NUMBER", "ref 7 [REDACTED:CARD_NUMBER]"),
    ("4111\u00a01111\u00a01111\u00a01111", "CARD_NUMBER", "[REDACTED:CARD_NUMBER]"),
    ("gb82 west 1234 5698 7654 32", "IBAN", "[REDACTED:IBAN]"),
    # the word after the number has four letters and looks like one more group
    ("from AT61 1904 3002 3457 3201 from the account", "IBAN", "from [REDACTED:IBAN] from the account"),
    ("ring (020) 7946 0958", "PHONE", "ring [REDACTED:PHONE]"),
    ("NI AB-12-34-56-C", "NATIONAL_ID", "NI [REDACTED:NATIONAL_ID]"),
    # an accented letter or "_" directly beside the number
    ("DE89 3704 0044 0532 0130 00\u00e9", "IBAN", "[REDACTED:IBAN]\u00e9"),
    ("NI_AB123456C_", "NATIONAL_ID", "NI_[REDACTED:NATIONAL_ID]_"),
    ("t\u00e902079460958", "PHONE", "t\u00e9[REDACTED:PHONE]"),
    ("ring +(44) 20 7946 0958", "PHONE", "ring [REDACTED:PHONE]"),
    # an extension or reference after the number
    ("0044 20 7946 0958 99", "PHONE", "[REDACTED:PHONE] 99"),
])
def test_numbers_next_to_other_text_are_found_whole(text, kind, left):
    # the vectors of data/SPEC.md, shared with the Java build
    found = detect_pii(text)
    assert found.kinds == (kind,) and found.redacted == left


def test_overlapping_card_hits_leave_nothing_behind():
    # 22 4111 1111 1111 passes Luhn too: stopping at that hit would leave the last four digits
    assert luhn_valid("22411111111111") and not luhn_valid("224111111111111111")
    assert detect_pii("22 4111 1111 1111 1111 9").redacted == "[REDACTED:CARD_NUMBER] 9"
    # two numbers side by side are one mark, however wide the gap (data/SPEC.md)
    assert detect_pii("5555 5555 5555 4444  4111111111111111").redacted == "[REDACTED:CARD_NUMBER]"


def test_other_numbers_are_not_cards():
    for text in ("section 4.2 of the 2025 policy", "4111 1111 1111 1112", "order 1234567890123456",
                 # the card number inside one unbroken group is not looked for: chance hits are common there
                 "batch 94111111111111111"):
        assert not detect_pii(text).found, text
