"""
Adversarial Verification Harness for fixtures/banking_fixtures.py.

Enforces negative-first testing, strict exact-literal assertions, Triple Assertion
Invariant (interface outcome, durable state, conservation invariant), zero swallowed
failures, zero mocking of SUT components, and dynamic MUTANT_MODULE_PATH loading.
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def load_sut() -> ModuleType:
    """Dynamically resolve the SUT module, honoring MUTANT_MODULE_PATH when set."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("_sut_mutant", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Unable to load mutant module from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return importlib.import_module("fixtures.banking_fixtures")


# ---------------------------------------------------------------------------
# 1. Negative-First & Boundary Verification: Fee, Audit Log & Account.transfer
# ---------------------------------------------------------------------------


def test_negative_transfer_zero_amount_rejected_no_mutation() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = alice.transfer(0, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_transfer_negative_amount_rejected_no_mutation() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = alice.transfer(-500, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_transfer_overdraft_without_fee_rejected() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 999)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = alice.transfer(1000, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 999
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 10999


def test_negative_transfer_overdraft_caused_by_fee_rejected() -> None:
    sut = load_sut()
    # 1001 cents incurs 100-cent fee -> total 1101 > 1100 balance
    alice = sut.Account("alice", 1100)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = alice.transfer(1001, bob)
    assert result is False

    # (2) Durable state
    assert alice.balance == 1100
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 11100


def test_negative_module_transfer_delegator_rejected() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = sut.transfer(alice, bob, 501)
    assert result is False

    # (2) Durable state
    assert alice.balance == 500
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 10500


# ---------------------------------------------------------------------------
# 2. Positive Parity & Exact Boundary Verification: Fee, Audit Log & Transfer
# ---------------------------------------------------------------------------


def test_calculate_fee_exact_boundaries() -> None:
    sut = load_sut()

    # (1) Interface outcome & type
    fee_zero = sut.calculate_fee(0)
    fee_below = sut.calculate_fee(999)
    fee_exact = sut.calculate_fee(1000)
    fee_above = sut.calculate_fee(1001)
    fee_large = sut.calculate_fee(5000)

    assert type(fee_zero) is int
    assert type(fee_exact) is int
    assert type(fee_above) is int
    assert fee_zero == 0
    assert fee_below == 0
    assert fee_exact == 0
    assert fee_above == 100
    assert fee_large == 100

    # (2) Durable state / purity check (repeat call identical)
    assert sut.calculate_fee(1000) == 0
    assert sut.calculate_fee(1001) == 100

    # (3) Conservation invariant (fee difference across boundary)
    assert fee_above - fee_exact == 100


def test_audit_log_structure_and_argument_order() -> None:
    sut = load_sut()

    # (1) Interface outcome
    entry = sut.audit_log("transfer_out", "acct_alpha", 2500)
    assert entry == {"event": "transfer_out", "account_id": "acct_alpha", "amount": 2500}

    # (2) Durable state (exact field types & values)
    assert entry["event"] == "transfer_out"
    assert entry["account_id"] == "acct_alpha"
    assert type(entry["amount"]) is int
    assert entry["amount"] == 2500

    # (3) Conservation invariant (exactly 3 keys)
    assert len(entry) == 3


def test_positive_transfer_no_fee_exact_balance_boundary() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 10000)
    assert repr(alice) == "Account('alice', balance=1000)"

    # (1) Interface outcome
    result = alice.transfer(1000, bob)
    assert result is True

    # (2) Durable state
    assert alice.balance == 0
    assert bob.balance == 11000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 11000
    assert len(alice.audit_records) + len(bob.audit_records) == 2


def test_positive_transfer_with_fee_exact_balance_boundary() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = alice.transfer(1001, bob)
    assert result is True

    # (2) Durable state
    assert alice.balance == 0
    assert bob.balance == 11001
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]

    # (3) Conservation invariant (balances + 100-cent fee == 11101)
    assert alice.balance + bob.balance + 100 == 11101
    assert len(alice.audit_records) + len(bob.audit_records) == 2


def test_positive_module_transfer_delegator_with_fee() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    # (1) Interface outcome
    result = sut.transfer(alice, bob, 2000)
    assert result is True

    # (2) Durable state
    assert alice.balance == 7900
    assert bob.balance == 7000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]

    # (3) Conservation invariant (balances + 100-cent fee == 15000)
    assert alice.balance + bob.balance + 100 == 15000
    assert len(alice.audit_records) + len(bob.audit_records) == 2


# ---------------------------------------------------------------------------
# 3. SettlementService: Negative-First Idempotency & State-Machine Guards
# ---------------------------------------------------------------------------


def test_settlement_valid_states_constant_exact() -> None:
    sut = load_sut()
    svc = sut.SettlementService()

    # (1) Interface outcome
    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")

    # (2) Durable state
    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert svc.get_state("nonexistent") is None

    # (3) Conservation invariant
    assert len(sut.VALID_STATES) == 5


@pytest.mark.parametrize("bad_key", ["", None, 12345])
def test_negative_initiate_malformed_idempotency_key_raises(bad_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.initiate("tx-1", alice, bob, 500, bad_key)  # type: ignore[arg-type]
    assert str(exc_info.value) == "Malformed key"

    # (2) Durable state
    assert svc.transactions == {}
    assert svc.get_state("tx-1") is None
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000
    assert len(alice.audit_records) + len(bob.audit_records) == 0


@pytest.mark.parametrize("bad_amount", [0, -1, -500])
def test_negative_initiate_non_positive_amount_rejected(bad_amount: int) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome
    result = svc.initiate("tx-bad-amt", alice, bob, bad_amount, "key-1")
    assert result is False

    # (2) Durable state
    assert svc.transactions == {}
    assert svc.get_state("tx-bad-amt") is None
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_initiate_duplicate_tx_id_rejected() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-dup", alice, bob, 500, "key-orig") is True

    # (1) Interface outcome
    result = svc.initiate("tx-dup", alice, bob, 900, "key-new")
    assert result is False

    # (2) Durable state (original tx preserved)
    assert svc.get_state("tx-dup") == "PENDING"
    assert svc.transactions["tx-dup"]["amount"] == 500
    assert svc.transactions["tx-dup"]["idempotency_key"] == "key-orig"

    # (3) Conservation invariant
    assert len(svc.transactions) == 1
    assert alice.balance + bob.balance == 20000


@pytest.mark.parametrize("bad_key", ["", None, 999])
def test_negative_begin_processing_malformed_key_raises(bad_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-bp-bad", alice, bob, 500, "key-1") is True

    # (1) Interface outcome
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.begin_processing("tx-bp-bad", bad_key)  # type: ignore[arg-type]
    assert str(exc_info.value) == "Malformed key"

    # (2) Durable state
    assert svc.get_state("tx-bp-bad") == "PENDING"
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_begin_processing_missing_tx_and_mismatch_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-bp-1", alice, bob, 500, "key-real") is True

    # (1a) Missing tx_id
    missing_res = svc.begin_processing("tx-missing", "key-real")
    assert missing_res is False
    assert svc.get_state("tx-missing") is None

    # (1b) Mismatched idempotency_key
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.begin_processing("tx-bp-1", "key-wrong")
    assert str(exc_info.value) == "Key mismatch"

    # (2) Durable state
    assert svc.get_state("tx-bp-1") == "PENDING"
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert len(svc.transactions) == 1
    assert alice.balance + bob.balance == 20000


def test_negative_begin_processing_wrong_state_rejected() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-bp-state", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-bp-state", "key-1") is True

    # (1) Interface outcome (cannot begin_processing again from PROCESSING)
    result = svc.begin_processing("tx-bp-state", "key-1")
    assert result is False

    # (2) Durable state
    assert svc.get_state("tx-bp-state") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_negative_settle_malformed_key_raises(bad_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-set-bad", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-set-bad", "key-1") is True

    # (1) Interface outcome
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.settle("tx-set-bad", bad_key)  # type: ignore[arg-type]
    assert str(exc_info.value) == "Malformed key"

    # (2) Durable state
    assert svc.get_state("tx-set-bad") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_settle_missing_pending_and_mismatch_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-pend", alice, bob, 500, "key-pend") is True
    assert svc.initiate("tx-proc", alice, bob, 500, "key-proc") is True
    assert svc.begin_processing("tx-proc", "key-proc") is True

    # (1a) Missing tx_id
    assert svc.settle("tx-nope", "key-pend") is False

    # (1b) Cannot settle from PENDING
    assert svc.settle("tx-pend", "key-pend") is False
    assert svc.get_state("tx-pend") == "PENDING"

    # (1c) Mismatched key on PROCESSING
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.settle("tx-proc", "key-wrong")
    assert str(exc_info.value) == "Key mismatch"

    # (2) Durable state
    assert svc.get_state("tx-proc") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_settle_insufficient_funds_transitions_to_failed() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-fail", alice, bob, 501, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True

    # (1) Interface outcome
    result = svc.settle("tx-fail", "key-fail")
    assert result is False

    # (2) Durable state (FAILED, key NOT in processed_keys, cannot re-settle)
    assert svc.get_state("tx-fail") == "FAILED"
    assert svc.processed_keys == set()
    assert svc.settle("tx-fail", "key-fail") is False
    assert alice.balance == 500
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 10500


def test_negative_settle_duplicate_idempotency_key_replay_rejected() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-1", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-1", "shared-key") is True
    assert svc.settle("tx-1", "shared-key") is True

    # Replay same idempotency_key on a second transaction
    assert svc.initiate("tx-2", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-2", "shared-key") is True

    # (1) Interface outcome
    replay_result = svc.settle("tx-2", "shared-key")
    assert replay_result is False

    # (2) Durable state (tx-2 not settled, balances reflect only tx-1)
    assert svc.get_state("tx-1") == "SETTLED"
    assert svc.get_state("tx-2") == "PROCESSING"
    assert svc.processed_keys == {"shared-key"}
    assert alice.balance == 9500
    assert bob.balance == 10500
    assert len(alice.audit_records) == 1
    assert len(bob.audit_records) == 1

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_settle_terminal_states_rejected() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-term", alice, bob, 500, "key-term") is True
    assert svc.begin_processing("tx-term", "key-term") is True
    assert svc.settle("tx-term", "key-term") is True

    # (1) Interface outcome (cannot re-settle SETTLED)
    assert svc.settle("tx-term", "key-term") is False

    # Refund and verify cannot re-settle REFUNDED
    assert svc.refund("tx-term", "key-term") is True
    assert svc.settle("tx-term", "key-term") is False

    # (2) Durable state
    assert svc.get_state("tx-term") == "REFUNDED"
    assert alice.balance == 10000
    assert bob.balance == 10000

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


@pytest.mark.parametrize("bad_key", ["", None, 777])
def test_negative_refund_malformed_key_raises(bad_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    assert svc.initiate("tx-ref-bad", alice, bob, 500, "key-ref") is True
    assert svc.begin_processing("tx-ref-bad", "key-ref") is True
    assert svc.settle("tx-ref-bad", "key-ref") is True

    # (1) Interface outcome
    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.refund("tx-ref-bad", bad_key)  # type: ignore[arg-type]
    assert str(exc_info.value) == "Malformed key"

    # (2) Durable state
    assert svc.get_state("tx-ref-bad") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 10500

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


def test_negative_refund_missing_wrong_state_and_mismatch_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-ref-pend", alice, bob, 500, "k-pend") is True
    assert svc.initiate("tx-ref-ok", alice, bob, 500, "k-ok") is True
    assert svc.begin_processing("tx-ref-ok", "k-ok") is True
    assert svc.settle("tx-ref-ok", "k-ok") is True

    # (1a) Missing tx_id
    assert svc.refund("tx-missing", "k-ok") is False

    # (1b) Wrong state (PENDING)
    assert svc.refund("tx-ref-pend", "k-pend") is False
    assert svc.get_state("tx-ref-pend") == "PENDING"

    # (1c) Mismatched key on SETTLED
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.refund("tx-ref-ok", "k-wrong")
    assert str(exc_info.value) == "Key mismatch"

    # (2) Durable state
    assert svc.get_state("tx-ref-ok") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 10500

    # (3) Conservation invariant
    assert alice.balance + bob.balance == 20000


# ---------------------------------------------------------------------------
# 4. Positive Parity: Full SettlementService Lifecycle
# ---------------------------------------------------------------------------


def test_positive_settlement_full_lifecycle_no_fee() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # Step 1: initiate -> PENDING
    assert svc.initiate("tx-life-1", alice, bob, 1000, "life-key-1") is True
    assert svc.get_state("tx-life-1") == "PENDING"
    assert alice.balance + bob.balance == 20000

    # Step 2: begin_processing -> PROCESSING
    assert svc.begin_processing("tx-life-1", "life-key-1") is True
    assert svc.get_state("tx-life-1") == "PROCESSING"
    assert alice.balance + bob.balance == 20000

    # Step 3: settle -> SETTLED
    assert svc.settle("tx-life-1", "life-key-1") is True
    assert svc.get_state("tx-life-1") == "SETTLED"
    assert svc.processed_keys == {"life-key-1"}
    assert alice.balance == 9000
    assert bob.balance == 11000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert alice.balance + bob.balance == 20000

    # Step 4: refund -> REFUNDED
    assert svc.refund("tx-life-1", "life-key-1") is True
    assert svc.get_state("tx-life-1") == "REFUNDED"
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.balance + bob.balance == 20000

    # Step 5: double refund rejected
    assert svc.refund("tx-life-1", "life-key-1") is False
    assert svc.get_state("tx-life-1") == "REFUNDED"
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.balance + bob.balance == 20000


def test_positive_settlement_full_lifecycle_with_fee() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # (1) Interface outcome across lifecycle
    assert svc.initiate("tx-life-fee", alice, bob, 2000, "life-key-fee") is True
    assert svc.begin_processing("tx-life-fee", "life-key-fee") is True
    assert svc.settle("tx-life-fee", "life-key-fee") is True

    # (2) Durable state after settle (2000 + 100 fee deducted from alice)
    assert svc.get_state("tx-life-fee") == "SETTLED"
    assert svc.processed_keys == {"life-key-fee"}
    assert alice.balance == 7900
    assert bob.balance == 12000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]

    # (3) Conservation invariant after settle
    assert alice.balance + bob.balance + 100 == 20000

    # Refund principal (2000)
    assert svc.refund("tx-life-fee", "life-key-fee") is True
    assert svc.get_state("tx-life-fee") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 10000
    assert alice.balance + bob.balance + 100 == 20000
