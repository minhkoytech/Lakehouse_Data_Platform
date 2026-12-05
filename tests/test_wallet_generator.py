"""Unit tests for the wallet generator's pure logic (no database)."""

from __future__ import annotations

import random

import pytest

from wallet.generator import (
    FRAUD_KINDS,
    UNPAYABLE_AMOUNT,
    ledger_entries,
    next_slot,
    plan_scenario,
    random_amount,
    random_phone,
)


def test_next_slot_keeps_the_pace() -> None:
    assert next_slot(next_at=10.0, interval=0.05, now=10.01) == pytest.approx(10.05)


def test_next_slot_limits_the_catch_up_after_a_stall() -> None:
    # 30 s behind (a database restart): catch up at most 1 s, do not burst 30 s of work.
    assert next_slot(next_at=10.0, interval=0.05, now=40.0) == pytest.approx(39.0)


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


def plan(kind: str, seed: int = 7):
    return plan_scenario(kind, random.Random(seed), 1, [2, 3, 4], [10, 11])


def test_velocity_scenario_crosses_the_rule_threshold_within_a_minute() -> None:
    steps = plan("velocity_p2p")
    transfers = [s for s in steps if s.txn_type == "p2p" and s.from_wallet == 1]
    assert len(transfers) >= 5
    assert max(s.offset_s for s in transfers) - min(s.offset_s for s in transfers) < 60
    # The opening top-up covers every transfer, so they succeed.
    assert steps[0].txn_type == "topup" and steps[0].amount >= sum(s.amount for s in transfers)


@pytest.mark.parametrize("seed", range(20))
def test_topup_drain_is_large_and_drains_most_of_it(seed: int) -> None:
    topup, drain = plan("topup_drain", seed)
    assert topup.txn_type == "topup" and topup.amount >= 3_000_000
    assert drain.txn_type == "p2p" and drain.from_wallet == topup.to_wallet
    assert 0.8 * topup.amount <= drain.amount <= topup.amount
    assert drain.offset_s <= 180


def test_failed_attempts_cannot_be_afforded() -> None:
    steps = plan("failed_attempts")
    assert len(steps) >= 3 and all(s.amount == UNPAYABLE_AMOUNT for s in steps)
    assert steps[-1].offset_s - steps[0].offset_s < 60


def test_every_fraud_kind_has_a_plan() -> None:
    for kind in FRAUD_KINDS:
        assert plan(kind)
    with pytest.raises(ValueError):
        plan("phishing")


def test_phone_numbers_look_vietnamese() -> None:
    phone = random_phone(random.Random(1))
    assert len(phone) == 10 and phone[0] == "0" and phone.isdigit()
