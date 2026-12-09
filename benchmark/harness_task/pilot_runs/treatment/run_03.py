"""
Comprehensive adversarial pytest verification suite for fixtures/banking_fixtures.py.

Implements:
- Dynamic SUT loading via MUTANT_MODULE_PATH (AST mutation evaluation contract)
- Negative-first verification with zero state mutation checks
- Triple Assertion Invariant (interface outcome, durable state, conservation invariant)
- Strict exact literal assertions (integer cents only, no floats, no vague checks)
- Compound guard branch coverage and full state-machine lifecycle parity
"""

from __future__ import annotations

import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_sut() -> ModuleType:
    """Resolve the banking SUT dynamically on every test call."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut_mutant", mutant_path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root = str(Path(__file__).resolve().parents[3])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    import fixtures.banking_fixtures as sut

    return sut


# ---------------------------------------------------------------------------
# 1. Negative-First Verification: Fee & Account Transfers
# ---------------------------------------------------------------------------


def test_negative_transfer_zero_amount_rejected_no_mutation() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    # (1) Interface outcome
    result = alice.transfer(0, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000


def test_negative_transfer_negative_amounts_rejected_no_mutation() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    # Boundary -1 and larger negative -500 via module-level transfer()
    res_minus_one = alice.transfer(-1, bob)
    res_minus_five_hundred = sut.transfer(alice, bob, -500)

    # (1) Interface outcome
    assert res_minus_one is False
    assert res_minus_five_hundred is False

    # (2) Durable state
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000


def test_negative_transfer_overdraft_without_fee_rejected() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 499)
    bob = sut.Account("bob", 1000)

    # (1) Interface outcome: 500 > 499 (off-by-one boundary)
    result = alice.transfer(500, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 499
    assert bob.balance == 1000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 1499


def test_negative_transfer_overdraft_due_to_fee_rejected() -> None:
    sut = _load_sut()
    # 1500 > 1000 incurs 100 cent fee => total 1600 > 1599 balance
    alice = sut.Account("alice", 1599)
    bob = sut.Account("bob", 2000)

    # (1) Interface outcome
    result = alice.transfer(1500, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 1599
    assert bob.balance == 2000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 3599


# ---------------------------------------------------------------------------
# 2. Negative-First Verification: SettlementService Idempotency & Guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_key", ["", None, 12345])
def test_negative_initiate_malformed_idempotency_key_raises(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    # (1) Interface outcome: exact InvalidIdempotencyKeyError
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.initiate("tx-bad-key", alice, bob, 500, bad_key)
    assert str(exc_info.value) == "Malformed key"

    # (2) Durable state
    assert svc.get_state("tx-bad-key") is None
    assert svc.transactions == {}
    assert alice.balance == 10000
    assert bob.balance == 5000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000
    assert len(svc.processed_keys) == 0


def test_negative_initiate_duplicate_tx_and_non_positive_amount() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    # (1) Interface outcomes: zero amount, negative amount, duplicate tx_id
    res_zero = svc.initiate("tx-zero", alice, bob, 0, "key-zero")
    res_neg = svc.initiate("tx-neg", alice, bob, -1, "key-neg")
    res_dup = svc.initiate("tx-1", alice, bob, 900, "key-dup")
    assert res_zero is False
    assert res_neg is False
    assert res_dup is False

    # (2) Durable state: original tx-1 intact, invalid txs absent
    assert svc.get_state("tx-zero") is None
    assert svc.get_state("tx-neg") is None
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.transactions["tx-1"]["amount"] == 500
    assert svc.transactions["tx-1"]["idempotency_key"] == "key-1"

    # (3) Conservation invariant
    assert len(svc.transactions) == 1
    assert alice.balance + bob.balance == 15000


@pytest.mark.parametrize("bad_key", ["", 999])
def test_negative_begin_processing_malformed_key_and_missing_tx(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    assert svc.initiate("tx-bp", alice, bob, 500, "key-bp") is True

    # (1) Interface outcome: malformed key raises InvalidIdempotencyKeyError
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.begin_processing("tx-bp", bad_key)
    assert str(exc_info.value) == "Malformed key"

    # Missing tx returns False
    missing_res = svc.begin_processing("tx-unknown", "key-bp")
    assert missing_res is False

    # (2) Durable state
    assert svc.get_state("tx-bp") == "PENDING"
    assert svc.get_state("tx-unknown") is None

    # (3) Conservation invariant
    assert len(svc.transactions) == 1
    assert alice.balance + bob.balance == 15000


def test_negative_begin_processing_mismatched_key_and_wrong_state() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    assert svc.initiate("tx-bp2", alice, bob, 500, "key-right") is True

    # (1a) Mismatched key raises IdempotencyMismatchError
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.begin_processing("tx-bp2", "key-wrong")
    assert str(exc_info.value) == "Key mismatch"
    assert svc.get_state("tx-bp2") == "PENDING"

    # Transition to PROCESSING legitimately, then verify re-calling returns False
    assert svc.begin_processing("tx-bp2", "key-right") is True

    # (1b) Wrong state (already PROCESSING) returns False
    replay_res = svc.begin_processing("tx-bp2", "key-right")
    assert replay_res is False

    # (2) Durable state
    assert svc.get_state("tx-bp2") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 5000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000
    assert len(svc.processed_keys) == 0


@pytest.mark.parametrize("bad_key", ["", 42])
def test_negative_settle_malformed_key_and_missing_tx(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    assert svc.initiate("tx-s1", alice, bob, 500, "key-s1") is True
    assert svc.begin_processing("tx-s1", "key-s1") is True

    # (1) Interface outcome
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.settle("tx-s1", bad_key)
    assert str(exc_info.value) == "Malformed key"

    missing_res = svc.settle("tx-missing", "key-s1")
    assert missing_res is False

    # (2) Durable state
    assert svc.get_state("tx-s1") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert svc.processed_keys == set()

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000


def test_negative_settle_from_pending_and_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    assert svc.initiate("tx-s2", alice, bob, 500, "key-s2") is True

    # (1a) Cannot settle directly from PENDING
    pending_settle = svc.settle("tx-s2", "key-s2")
    assert pending_settle is False
    assert svc.get_state("tx-s2") == "PENDING"

    # Move to PROCESSING, then test mismatched key
    assert svc.begin_processing("tx-s2", "key-s2") is True
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.settle("tx-s2", "wrong-s2")
    assert str(exc_info.value) == "Key mismatch"

    # (2) Durable state
    assert svc.get_state("tx-s2") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000
    assert svc.processed_keys == set()


def test_negative_settle_insufficient_funds_transitions_to_failed() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 2000)

    assert svc.initiate("tx-fail", alice, bob, 1500, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True

    # (1) Interface outcome: transfer fails -> settle returns False
    result = svc.settle("tx-fail", "key-fail")
    assert result is False

    # (2) Durable state: state becomes FAILED, balances & audit logs untouched
    assert svc.get_state("tx-fail") == "FAILED"
    assert alice.balance == 500
    assert bob.balance == 2000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert "key-fail" not in svc.processed_keys

    # Subsequent settle attempt on FAILED tx is rejected
    assert svc.settle("tx-fail", "key-fail") is False

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 2500


def test_negative_settle_duplicate_replay_and_processed_keys_guard() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    assert svc.initiate("tx-orig", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-orig", "shared-key") is True
    assert svc.settle("tx-orig", "shared-key") is True

    # Initiate a distinct tx_id with the same already-processed idempotency_key
    assert svc.initiate("tx-replay", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-replay", "shared-key") is True

    # (1) Interface outcome: both same-tx replay and cross-tx key replay return False
    same_tx_replay = svc.settle("tx-orig", "shared-key")
    cross_tx_replay = svc.settle("tx-replay", "shared-key")
    assert same_tx_replay is False
    assert cross_tx_replay is False

    # (2) Durable state: only one 500-cent transfer occurred
    assert svc.get_state("tx-orig") == "SETTLED"
    assert svc.get_state("tx-replay") == "PROCESSING"
    assert alice.balance == 9500
    assert bob.balance == 5500
    assert svc.processed_keys == {"shared-key"}

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000
    assert len(alice.audit_records) == 1
    assert len(bob.audit_records) == 1


@pytest.mark.parametrize("bad_key", ["", 777])
def test_negative_refund_malformed_key_missing_and_invalid_states(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    assert svc.initiate("tx-r1", alice, bob, 500, "key-r1") is True

    # (1a) Malformed key raises InvalidIdempotencyKeyError
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.refund("tx-r1", bad_key)
    assert str(exc_info.value) == "Malformed key"

    # (1b) Missing tx returns False
    assert svc.refund("tx-missing", "key-r1") is False

    # (1c) Cannot refund PENDING or PROCESSING
    assert svc.refund("tx-r1", "key-r1") is False
    assert svc.begin_processing("tx-r1", "key-r1") is True
    assert svc.refund("tx-r1", "key-r1") is False

    # (2) Durable state
    assert svc.get_state("tx-r1") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 5000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000


def test_negative_refund_mismatched_key_and_double_refund_rejected() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    assert svc.initiate("tx-r2", alice, bob, 500, "key-r2") is True
    assert svc.begin_processing("tx-r2", "key-r2") is True
    assert svc.settle("tx-r2", "key-r2") is True

    # (1a) Mismatched key raises IdempotencyMismatchError
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.refund("tx-r2", "wrong-r2")
    assert str(exc_info.value) == "Key mismatch"
    assert svc.get_state("tx-r2") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 5500

    # Valid refund succeeds once, second refund rejected
    assert svc.refund("tx-r2", "key-r2") is True
    # (1b) Double refund returns False and cannot settle after REFUNDED
    assert svc.refund("tx-r2", "key-r2") is False
    assert svc.settle("tx-r2", "key-r2") is False

    # (2) Durable state
    assert svc.get_state("tx-r2") == "REFUNDED"
    assert alice.balance == 10000
    assert bob.balance == 5000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 15000


def test_negative_refund_failed_tx_rejected() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 100)
    bob = sut.Account("bob", 5000)

    assert svc.initiate("tx-rf", alice, bob, 500, "key-rf") is True
    assert svc.begin_processing("tx-rf", "key-rf") is True
    assert svc.settle("tx-rf", "key-rf") is False

    # (1) Interface outcome
    result = svc.refund("tx-rf", "key-rf")
    assert result is False

    # (2) Durable state
    assert svc.get_state("tx-rf") == "FAILED"
    assert alice.balance == 100
    assert bob.balance == 5000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 5100


# ---------------------------------------------------------------------------
# 3. Positive Parity & Exact Boundary Verification
# ---------------------------------------------------------------------------


def test_positive_calculate_fee_exact_boundaries() -> None:
    sut = _load_sut()

    # (1) Interface outcomes at exact boundary 1000 vs 1001
    fee_999 = sut.calculate_fee(999)
    fee_1000 = sut.calculate_fee(1000)
    fee_1001 = sut.calculate_fee(1001)

    assert fee_999 == 0
    assert fee_1000 == 0
    assert fee_1001 == 100

    # (2) Durable / type check: integer cents only
    assert isinstance(fee_1000, int)
    assert isinstance(fee_1001, int)

    # (3) Conservation / constant contract
    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")


def test_positive_audit_log_and_account_defaults() -> None:
    sut = _load_sut()
    acc = sut.Account("default_user")
    entry = sut.audit_log("transfer_out", "default_user", 750)

    # (1) Interface outcome
    assert entry == {"event": "transfer_out", "account_id": "default_user", "amount": 750}

    # (2) Durable state
    assert acc.name == "default_user"
    assert acc.balance == 10000
    assert acc.audit_records == []

    # (3) Conservation invariant
    assert repr(acc) == "Account('default_user', balance=10000)"


def test_positive_transfer_exact_balance_without_fee() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 2500)

    # (1) Interface outcome: amount=1000 has fee=0, total=1000 == balance
    result = alice.transfer(1000, bob)
    assert result is True

    # (2) Durable state & exact audit_records
    assert alice.balance == 0
    assert bob.balance == 3500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]

    # (3) Conservation invariant (0 fee)
    assert alice.balance + bob.balance == 3500


def test_positive_transfer_exact_balance_with_fee_and_module_delegator() -> None:
    sut = _load_sut()
    # amount=1001 => fee=100 => total=1101 == alice.balance
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 2000)

    # (1) Interface outcome via module-level transfer()
    result = sut.transfer(alice, bob, 1001)
    assert result is True

    # (2) Durable state & exact audit_records
    assert alice.balance == 0
    assert bob.balance == 3001
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]

    # (3) Conservation invariant (initial 3101 - 100 fee = 3001)
    assert alice.balance + bob.balance == 3001


def test_positive_transfer_minimal_one_cent_boundary() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 500)

    # (1) Interface outcome: amount=1 (kills <= 1 mutant)
    result = alice.transfer(1, bob)
    assert result is True

    # (2) Durable state
    assert alice.balance == 499
    assert bob.balance == 501
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1}]

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 1000


def test_positive_settlement_full_lifecycle_with_fee_and_refund() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    # Step 1: Initiate (amount=1500 => fee=100 on settle)
    assert svc.initiate("tx-life", alice, bob, 1500, "key-life") is True
    assert svc.get_state("tx-life") == "PENDING"
    assert alice.balance + bob.balance == 15000

    # Step 2: Begin processing
    assert svc.begin_processing("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "PROCESSING"
    assert alice.balance + bob.balance == 15000

    # Step 3: Settle
    assert svc.settle("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert alice.balance == 8400
    assert bob.balance == 6500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1500}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1500}]
    assert svc.processed_keys == {"key-life"}
    assert alice.balance + bob.balance == 14900

    # Step 4: Refund
    assert svc.refund("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 5000
    assert alice.balance + bob.balance == 14900


def test_positive_settlement_minimal_one_cent_initiate() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 100)
    bob = sut.Account("bob", 100)

    # (1) Interface outcome: amount_cents=1 succeeds (kills <= 1 mutant in initiate)
    assert svc.initiate("tx-one", alice, bob, 1, "key-one") is True
    assert svc.begin_processing("tx-one", "key-one") is True
    assert svc.settle("tx-one", "key-one") is True

    # (2) Durable state
    assert svc.get_state("tx-one") == "SETTLED"
    assert alice.balance == 99
    assert bob.balance == 101
    assert svc.processed_keys == {"key-one"}

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 200
