"""Unit tests for the wallet generator's pure logic (no database)."""

from __future__ import annotations

import random

import pytest

from wallet.generator import ledger_entries, random_amount, random_phone


@pytest.mark.parametrize(
    ("txn_type", "kwargs"),
    [
        ("topup", {"to_wallet": 7}),
        ("p2p", {"from_wallet": 7, "to_wallet": 8}),
        ("payment", {"from_wallet": 7, "merchant": 3}),
        ("refund", {"to_wallet": 7, "merchant": 3}),
    ],
)
def test_ledger_entries_balance_to_zero(txn_type: str, kwargs: dict) -> None:
    entries = ledger_entries(txn_type, 150_000, **kwargs)
    assert sum(amount for _, _, amount in entries) == 0
    assert all(amount != 0 for _, _, amount in entries)


def test_wallet_entries_carry_the_wallet_id() -> None:
    entries = ledger_entries("p2p", 10_000, from_wallet=7, to_wallet=8)
    assert entries == [("wallet:7", 7, -10_000), ("wallet:8", 8, 10_000)]


def test_unknown_type_is_rejected() -> None:
    with pytest.raises(ValueError):
        ledger_entries("withdrawal", 1_000)


@pytest.mark.parametrize("txn_type", ["topup", "p2p", "payment"])
def test_amounts_are_positive_whole_thousands(txn_type: str) -> None:
    rng = random.Random(42)
    amounts = [random_amount(txn_type, rng) for _ in range(1_000)]
    assert all(a > 0 and a % 1_000 == 0 for a in amounts)


def test_phone_numbers_look_vietnamese() -> None:
    phone = random_phone(random.Random(1))
    assert len(phone) == 10 and phone[0] == "0" and phone.isdigit()
