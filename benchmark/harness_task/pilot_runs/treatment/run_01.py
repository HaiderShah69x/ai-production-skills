"""
Adversarial Verification Harness for fixtures/banking_fixtures.py.

Implements:
- Dynamic SUT loading via MUTANT_MODULE_PATH (with fallback to fixtures.banking_fixtures)
- Negative-first adversarial coverage and positive parity
- Strict literal assertions and the Triple Assertion Invariant
  (interface outcome, durable state, conservation invariant)
- Zero swallowed failures and zero SUT mocking
"""

import importlib.util
import os
import sys

import pytest

_REPO_ROOT = os.path.abspath(
    os.path.join(os.path.dirname(__file__), "..", "..", "..", "..")
)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)


def load_sut():
    """Dynamically resolve the SUT module on every call."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Failed to load SUT spec from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    import fixtures.banking_fixtures as sut

    return sut


# ---------------------------------------------------------------------------
# 1. Negative-First Account & Transfer Tests
# ---------------------------------------------------------------------------


def test_account_transfer_rejects_zero_amount_with_zero_mutation():
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(0, bob)

    # (1) Interface outcome
    assert result is False
    # (2) Durable state
    assert alice.balance == 10000
    assert bob.balance == 5000
    # (3) Conservation & audit-log invariant
    assert alice.balance + bob.balance == initial_total
    assert alice.audit_records == []
    assert bob.audit_records == []


def test_account_transfer_rejects_negative_amount_with_zero_mutation():
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(-500, bob)

    assert result is False
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.balance + bob.balance == initial_total
    assert alice.audit_records == []
    assert bob.audit_records == []


def test_account_transfer_rejects_overdraft_including_fee_boundary():
    sut = load_sut()
    # 1001 cents incurs 100 cents fee -> total 1101 > 1100 balance
    alice = sut.Account("alice", 1100)
    bob = sut.Account("bob", 2000)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(1001, bob)

    assert result is False
    assert alice.balance == 1100
    assert bob.balance == 2000
    assert alice.balance + bob.balance == initial_total
    assert alice.audit_records == []
    assert bob.audit_records == []


def test_module_transfer_rejects_invalid_amount_with_zero_mutation():
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)
    initial_total = alice.balance + bob.balance

    result = sut.transfer(alice, bob, -1)

    assert result is False
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.balance + bob.balance == initial_total
    assert alice.audit_records == []
    assert bob.audit_records == []


# ---------------------------------------------------------------------------
# 2. Positive Parity & Boundary Tests for Fee, Audit Log, Account, Transfer
# ---------------------------------------------------------------------------


def test_calculate_fee_exact_thresholds_and_integer_type():
    sut = load_sut()

    fee_at_1 = sut.calculate_fee(1)
    fee_at_999 = sut.calculate_fee(999)
    fee_at_1000 = sut.calculate_fee(1000)
    fee_at_1001 = sut.calculate_fee(1001)
    fee_at_5000 = sut.calculate_fee(5000)

    assert fee_at_1 == 0
    assert fee_at_999 == 0
    assert fee_at_1000 == 0
    assert fee_at_1001 == 100
    assert fee_at_5000 == 100
    assert type(fee_at_1000) is int
    assert type(fee_at_1001) is int


def test_audit_log_returns_exact_immutable_structure():
    sut = load_sut()

    entry = sut.audit_log("transfer_out", "acct_alice", 2500)

    assert entry == {
        "event": "transfer_out",
        "account_id": "acct_alice",
        "amount": 2500,
    }
    assert type(entry["amount"]) is int
    assert len(entry) == 3


def test_account_default_balance_and_minimum_positive_transfer():
    sut = load_sut()
    alice = sut.Account("alice")
    bob = sut.Account("bob", 0)

    assert alice.name == "alice"
    assert alice.balance == 10000
    assert alice.audit_records == []

    result = alice.transfer(1, bob)

    assert result is True
    assert alice.balance == 9999
    assert bob.balance == 1
    assert alice.balance + bob.balance == 10000
    assert alice.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1}
    ]
    assert bob.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1}
    ]


def test_account_transfer_exact_balance_boundary_no_fee():
    sut = load_sut()
    # 1000 cents has 0 fee, so total == 1000 == balance must succeed
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 500)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(1000, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1500
    assert alice.balance + bob.balance == initial_total
    assert alice.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert bob.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]


def test_account_transfer_exact_balance_boundary_with_fee():
    sut = load_sut()
    # 1001 cents incurs 100 cents fee -> total 1101 == balance must succeed
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 500)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(1001, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1501
    assert alice.balance + bob.balance + 100 == initial_total
    assert alice.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1001}
    ]
    assert bob.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1001}
    ]


def test_module_transfer_positive_parity_with_fee_and_audit_logs():
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 2000)
    initial_total = alice.balance + bob.balance

    result = sut.transfer(alice, bob, 2500)

    assert result is True
    assert alice.balance == 7400
    assert bob.balance == 4500
    assert alice.balance + bob.balance + 100 == initial_total
    assert alice.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 2500}
    ]
    assert bob.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 2500}
    ]


# ---------------------------------------------------------------------------
# 3. Negative-First SettlementService Tests (Guards, Keys, State Machine)
# ---------------------------------------------------------------------------


def test_settlement_valid_states_constant():
    sut = load_sut()

    assert sut.VALID_STATES == (
        "PENDING",
        "PROCESSING",
        "SETTLED",
        "FAILED",
        "REFUNDED",
    )
    assert len(sut.VALID_STATES) == 5


def test_settlement_initiate_rejects_empty_and_non_string_idempotency_keys():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.initiate("tx-empty", alice, bob, 500, "")
    assert svc.transactions == {}
    assert svc.get_state("tx-empty") is None

    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.initiate("tx-none", alice, bob, 500, None)  # type: ignore[arg-type]
    assert svc.transactions == {}

    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.initiate("tx-int", alice, bob, 500, 12345)  # type: ignore[arg-type]
    assert svc.transactions == {}
    assert alice.balance + bob.balance == 20000


def test_settlement_initiate_rejects_non_positive_amount_and_duplicate_tx_id():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    res_zero = svc.initiate("tx-zero", alice, bob, 0, "key-zero")
    assert res_zero is False
    assert svc.get_state("tx-zero") is None
    assert len(svc.transactions) == 0

    res_neg = svc.initiate("tx-neg", alice, bob, -200, "key-neg")
    assert res_neg is False
    assert svc.get_state("tx-neg") is None
    assert len(svc.transactions) == 0

    res_ok = svc.initiate("tx-1", alice, bob, 500, "key-1")
    assert res_ok is True
    assert svc.get_state("tx-1") == "PENDING"
    assert len(svc.transactions) == 1

    res_dup = svc.initiate("tx-1", alice, bob, 900, "key-other")
    assert res_dup is False
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.transactions["tx-1"]["amount"] == 500
    assert svc.transactions["tx-1"]["idempotency_key"] == "key-1"
    assert alice.balance + bob.balance == 20000


def test_settlement_begin_processing_rejects_malformed_key_unknown_tx_and_mismatch():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # Unknown tx_id
    assert svc.begin_processing("missing-tx", "key-1") is False
    assert svc.transactions == {}

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    # Empty and non-string keys
    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.begin_processing("tx-1", "")
    assert svc.get_state("tx-1") == "PENDING"

    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.begin_processing("tx-1", 999)  # type: ignore[arg-type]
    assert svc.get_state("tx-1") == "PENDING"

    # Mismatched key
    with pytest.raises(sut.IdempotencyMismatchError):
        svc.begin_processing("tx-1", "wrong-key")
    assert svc.get_state("tx-1") == "PENDING"
    assert alice.balance + bob.balance == 20000


def test_settlement_begin_processing_rejects_non_pending_states():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.get_state("tx-1") == "PROCESSING"

    # Calling begin_processing again on PROCESSING must return False
    res_again = svc.begin_processing("tx-1", "key-1")
    assert res_again is False
    assert svc.get_state("tx-1") == "PROCESSING"
    assert alice.balance + bob.balance == 20000


def test_settlement_settle_rejects_malformed_key_unknown_tx_and_pending_state():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # Unknown tx_id
    assert svc.settle("unknown-tx", "key-1") is False
    assert svc.processed_keys == set()

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    # Malformed keys
    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.settle("tx-1", "")
    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.settle("tx-1", 42)  # type: ignore[arg-type]
    assert svc.get_state("tx-1") == "PENDING"

    # Cannot settle directly from PENDING (must go through PROCESSING)
    res_pending = svc.settle("tx-1", "key-1")
    assert res_pending is False
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.processed_keys == set()
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.audit_records == []


def test_settlement_settle_rejects_mismatched_key_in_processing_state():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError):
        svc.settle("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance == 10000
    assert bob.balance == 10000
    assert alice.audit_records == []
    assert bob.audit_records == []


def test_settlement_settle_overdraft_transitions_to_failed_and_blocks_retry():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 1000)

    assert svc.initiate("tx-fail", alice, bob, 1500, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True

    res_settle = svc.settle("tx-fail", "key-fail")

    assert res_settle is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in svc.processed_keys
    assert alice.balance == 500
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 1500
    assert alice.audit_records == []
    assert bob.audit_records == []

    # Retrying settle on a FAILED transaction must return False
    res_retry = svc.settle("tx-fail", "key-fail")
    assert res_retry is False
    assert svc.get_state("tx-fail") == "FAILED"


def test_settlement_settle_rejects_duplicate_processed_key_replay():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    assert svc.initiate("tx-1", alice, bob, 500, "key-shared") is True
    assert svc.begin_processing("tx-1", "key-shared") is True
    assert svc.settle("tx-1", "key-shared") is True
    assert svc.get_state("tx-1") == "SETTLED"

    # Replaying settle on tx-1 with same key
    assert svc.settle("tx-1", "key-shared") is False
    assert alice.balance == 9500
    assert bob.balance == 10500

    # A second transaction using an already-processed key cannot settle
    assert svc.initiate("tx-2", alice, bob, 500, "key-shared") is True
    assert svc.begin_processing("tx-2", "key-shared") is True
    assert svc.settle("tx-2", "key-shared") is False
    assert svc.get_state("tx-2") == "PROCESSING"
    assert alice.balance == 9500
    assert bob.balance == 10500
    assert alice.balance + bob.balance == 20000
    assert len(alice.audit_records) == 1
    assert len(bob.audit_records) == 1


def test_settlement_refund_rejects_malformed_key_unknown_tx_non_settled_and_mismatch():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 10000)

    # Unknown tx_id
    assert svc.refund("unknown-tx", "key-1") is False

    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    # Malformed keys
    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.refund("tx-1", "")
    with pytest.raises(sut.InvalidIdempotencyKeyError):
        svc.refund("tx-1", 777)  # type: ignore[arg-type]

    # Cannot refund from PENDING or PROCESSING
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"

    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # Settle, then test mismatched key on refund
    assert svc.settle("tx-1", "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError):
        svc.refund("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 10500
    assert alice.balance + bob.balance == 20000


# ---------------------------------------------------------------------------
# 4. Positive Parity Full Settlement Lifecycle (Initiate -> Process -> Settle -> Refund)
# ---------------------------------------------------------------------------


def test_settlement_full_lifecycle_settle_and_refund_conservation():
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 2000)
    initial_total = alice.balance + bob.balance

    # 1. Initiate
    init_ok = svc.initiate("tx-life", alice, bob, 2500, "key-life")
    assert init_ok is True
    assert svc.get_state("tx-life") == "PENDING"
    assert alice.balance == 10000
    assert bob.balance == 2000

    # 2. Begin processing
    proc_ok = svc.begin_processing("tx-life", "key-life")
    assert proc_ok is True
    assert svc.get_state("tx-life") == "PROCESSING"
    assert alice.balance == 10000
    assert bob.balance == 2000

    # 3. Settle (2500 + 100 fee deducted from alice; 2500 credited to bob)
    settle_ok = svc.settle("tx-life", "key-life")
    assert settle_ok is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert "key-life" in svc.processed_keys
    assert alice.balance == 7400
    assert bob.balance == 4500
    assert alice.balance + bob.balance + 100 == initial_total
    assert alice.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 2500}
    ]
    assert bob.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 2500}
    ]

    # 4. Refund (2500 returned from bob to alice; fee remains deducted)
    refund_ok = svc.refund("tx-life", "key-life")
    assert refund_ok is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 2000
    assert alice.balance + bob.balance + 100 == initial_total

    # 5. Cannot re-refund or re-settle an already REFUNDED transaction
    assert svc.refund("tx-life", "key-life") is False
    assert svc.settle("tx-life", "key-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 2000
